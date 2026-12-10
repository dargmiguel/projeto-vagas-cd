import argparse
import logging
import os
import sys
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, List, Optional

from dotenv import load_dotenv
import polars as pl
from pydantic import BaseModel, Field, ValidationError, field_validator
import requests

from src.bronze.job_schema import BRONZE_SCHEMA
from src.utils.checkpoint_manager import CheckpointManager


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger(__name__)

BASE_DIR = Path(os.getenv("DATA_PATH", "data"))


class GupyJobPayload(BaseModel):
    id: str = Field(..., description="ID da vaga, garantindo conversão automática para string")
    companyId: Optional[int] = None
    name: str
    description: Optional[str] = ""
    careerPageId: Optional[int] = None
    careerPageName: Optional[str] = None
    careerPageLogo: Optional[str] = None
    careerPageUrl: Optional[str] = None
    type: Optional[str] = None
    publishedDate: str
    applicationDeadline: Optional[str] = None
    isRemoteWork: Optional[bool] = False
    city: Optional[str] = None
    state: Optional[str] = None
    country: Optional[str] = None
    jobUrl: Optional[str] = None
    badges: List[str] = Field(default_factory=list)
    workplaceType: Optional[str] = None
    disabilities: Optional[bool] = False

    # Configuração do Pydantic V2 para ignorar campos adicionais inesperados da API
    model_config = {
        "populate_by_name": True,
        "extra": "ignore",
        "coerce_numbers_to_str": True
    }

    @field_validator("publishedDate")
    @classmethod
    def validate_published_date(cls, v: str) -> str:
        """Garante que a data de publicação segue o padrão ISO e é parseável."""
        try:
            datetime.fromisoformat(v.replace("Z", "+00:00"))
            return v
        except ValueError:
            raise ValueError(f"publishedDate fora do padrão ISO 8601: {v}")

    @field_validator("badges", mode="before")
    @classmethod
    def validate_badges(cls, v: Any) -> List[str]:
        """Trata o campo badges que pode vir como lista de strings, dicionário ou None."""
        if v is None:
            return []
        if isinstance(v, dict):
            return [k for k, val in v.items() if val]
        if isinstance(v, list):
            return [str(item) for item in v]
        return []


@dataclass(frozen=True)
class Config:
    api_url: str
    limit: int = 100
    sleep_ok: float = 1
    sleep_error: float = 10
    timeout: int = 30
    max_pages: int = 99
    max_offset: int = 9900
    max_old_consecutive: int = 10

    @classmethod
    def from_env(cls):
        load_dotenv()
        api_url = os.getenv("GUPY_API")
        if not api_url:
            raise ValueError("A variável de ambiente GUPY_API não está definida.")
        return cls(api_url=api_url)

# ====================== 2. HELPERS (COLETA) ======================


def extrair_vagas(
    session: requests.Session,
    api_url: str,
    offset: int,
    limit: int,
    timeout: int,
) -> Optional[List[dict]]:
    """Fetch one unfiltered page of all Gupy jobs."""
    try:
        resp = session.get(
            api_url,
            params={"limit": limit, "offset": offset},
            timeout=timeout,
        )
        resp.raise_for_status()
        return resp.json().get("data", [])
    except Exception as e:
        logger.error("Gupy request failed at offset %s: %s", offset, e)
        return None

def validar_e_enriquecer(job: dict, modo: str, offset: int) -> Optional[dict]:
    """Valida data e adiciona as colunas de metadados usando Pydantic.
        Args:
        job (dict): Dicionário da vaga.
        modo (str): Modo de execução (full/incremental).
        offset (int): Offset atual (para rastreamento).
    Returns:
        dict | None: Vaga enriquecida ou None se inválida.
    """
    try:
        vaga_validada = GupyJobPayload.model_validate(job)
        job_dict = vaga_validada.model_dump()
    except ValidationError as e:
        logger.warning(
            f"\nFalha no contrato de dados para vaga {job.get('id', 'desconhecido')}: {e.errors()}"
        )
        return None

    agora = datetime.now()

    job_dict.update({
        "_horario_ingestao": agora,
        "_partition_date": agora.date(),
        "_source": "gupy",
        "_offset": offset,
        "_modo": modo,
    })
    return job_dict

# ====================== 3. SALVAR EM DELTA ======================

def salvar_bronze_delta(vagas: list[dict], modo_pipeline: str) -> Path:
    """Salva os dados em formato Delta Lake.
    Args:
        vagas (list[dict]): Lista de vagas coletadas.
        modo_pipeline (str): Modo de execução (full/incremental).
    Returns:
        Path: Caminho onde os dados foram salvos.
    """
    base_path = (BASE_DIR / "bronze_delta" / "gupy").resolve()

    if not vagas:
        return base_path

    df = pl.DataFrame(vagas, schema=BRONZE_SCHEMA, orient="row")

    base_path.mkdir(parents=True, exist_ok=True)


    modo_escrita: Literal["append", "overwrite"] = "overwrite" if modo_pipeline == "full" else "append"

    logger.info(f"\nSalvando {len(df)} vagas em Delta ({modo_escrita})...")

    df.write_delta(
        base_path.as_posix(),
        mode=modo_escrita,
        # Particionamento por DIA para evitar excesso de arquivos
        delta_write_options={
            "schema_mode": "merge",  # Aceita colunas novas no futuro
            "partition_by": ["_partition_date"],
        }
    )
    return base_path

def decidir_modo(modo: str, checkpoint: dict | None) -> tuple[str, str | None]:
    """Choose full or incremental ingestion from the saved publication checkpoint."""
    if modo == "full":
        return "full", None

    if modo == "auto" and not checkpoint:
        logger.info("Sem checkpoint anterior. Iniciando FULL LOAD.")
        return "full", None

    ultima_data = checkpoint.get("ultima_data_publicacao") if checkpoint else None
    logger.info("Iniciando INCREMENTAL a partir de: %s", ultima_data)
    return "incremental", ultima_data

def coletar_vagas_bronze(modo: str = "auto"):
    """Collect every Gupy job page and save Bronze records for later classification."""
    config = Config.from_env()
    ckpt_mgr = CheckpointManager(source="gupy_bronze")
    checkpoint = ckpt_mgr.carregar_checkpoint()
    modo_exec, ultima_data_known = decidir_modo(modo, checkpoint)
    is_incremental = modo_exec == "incremental"

    session = requests.Session()
    vagas_buffer = []
    seen_ids: set[str] = set()
    data_recente = None
    offset = 0
    paginas = 0
    antigas_consec = 0
    logger.info("Iniciando coleta Gupy (%s) de todas as vagas.", modo_exec)

    try:
        while paginas < config.max_pages and offset <= config.max_offset:
            jobs = None
            for attempt in range(6):
                jobs = extrair_vagas(
                    session,
                    config.api_url,
                    offset,
                    config.limit,
                    config.timeout,
                )
                if jobs is not None:
                    break
                if attempt < 5:
                    time.sleep(config.sleep_error)

            if jobs is None:
                logger.warning("Encerrando coleta no offset %s após erros de requisição.", offset)
                break

            if not jobs:
                logger.info("API não retornou mais vagas no offset %s.", offset)
                break

            stop_signal = False
            novas_pagina = 0
            for job in jobs:
                job_processed = validar_e_enriquecer(job, modo_exec, offset)
                if not job_processed:
                    continue

                job_id = job_processed["id"]
                if job_id in seen_ids:
                    continue
                seen_ids.add(job_id)

                pub_date = job_processed["publishedDate"]
                if data_recente is None or pub_date > data_recente:
                    data_recente = pub_date

                if is_incremental and ultima_data_known and pub_date <= ultima_data_known:
                    antigas_consec += 1
                    if antigas_consec >= config.max_old_consecutive:
                        stop_signal = True
                        break
                    continue

                antigas_consec = 0
                vagas_buffer.append(job_processed)
                novas_pagina += 1

            logger.info(
                "Gupy offset %s: %s retornadas, %s novas.",
                offset,
                len(jobs),
                novas_pagina,
            )

            paginas += 1
            offset += config.limit

            if stop_signal:
                logger.info(
                    "Limite incremental atingido: %s vagas antigas consecutivas.",
                    config.max_old_consecutive,
                )
                break

            time.sleep(config.sleep_ok)
    except KeyboardInterrupt:
        logger.warning("Gupy collection interrupted; saving collected jobs.")
    finally:
        session.close()

    caminho = salvar_bronze_delta(vagas_buffer, modo_pipeline=modo_exec)
    if vagas_buffer:
        ckpt_mgr.salvar_checkpoint(
            ultima_data_publicacao=data_recente,
            total_vagas=len(vagas_buffer),
            metadata={
                "modo": modo_exec,
                "delta_path": caminho.as_posix(),
                "particao": str(datetime.now().date()),
            },
        )
        logger.info("Gupy checkpoint updated through %s", data_recente)
    else:
        logger.info("No new Gupy jobs to save.")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["auto", "full", "incremental"], default="auto")
    args = parser.parse_args()

    coletar_vagas_bronze(modo=args.mode)