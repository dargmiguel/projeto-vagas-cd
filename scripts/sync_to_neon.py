import os
import logging
from datetime import date, datetime, time, timedelta
from pathlib import Path

import polars as pl
from dotenv import load_dotenv
from sqlalchemy import (
    Column,
    Integer,
    String,
    Text,
    DateTime,
    Date,
    Boolean,
    create_engine,
    text,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import DeclarativeBase, Session

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

load_dotenv()


PROJECT_ROOT = Path(__file__).resolve().parent.parent
DELTA_PATH = PROJECT_ROOT / "data" / "gold_delta" / "dim_vagas"

CHUNK_SIZE = 1000
RETENTION_DAYS = 10

COLUMNS_NEEDED = [
    "vaga_id", "fonte", "titulo", "descricao_limpa", "empresa", "localizacao",
    "modalidade", "nivel", "area_principal", "skills_tech", "skills_soft",
    "is_tech", "data_publicacao", "data_expiracao", "url",
]

class Base(DeclarativeBase):
    pass

class Vaga(Base):
    __tablename__ = "vagas"
    vaga_id = Column(String, primary_key=True)
    fonte = Column(String)
    titulo = Column(String, nullable=False)
    descricao_limpa = Column(Text, nullable=False)
    empresa = Column(String)
    localizacao = Column(String)
    modalidade = Column(String)
    nivel = Column(String)
    area_principal = Column(String)
    skills_tech = Column(Text)
    skills_soft = Column(Text)
    is_tech = Column(Boolean)
    data_publicacao = Column(DateTime)
    data_expiracao = Column(Date)
    url = Column(String)


def get_engine():
    database_url = os.getenv("NEON_DATABASE_URL")
    if not database_url:
        raise RuntimeError("Variavel de ambiente NEON_DATABASE_URL nao definida.")
    return create_engine(
        database_url,
        pool_pre_ping=True,
        pool_size=5,
    )

def load_dim_vagas() -> pl.DataFrame | None:
    if not DELTA_PATH.exists():
        logger.warning("Caminho do Delta Lake nao encontrado: %s", DELTA_PATH)
        return None

    logger.info(f"Carregando dados de {DELTA_PATH}")
    return pl.read_delta(str(DELTA_PATH))

def prepare_dataframe(df: pl.DataFrame) -> pl.DataFrame:
    for col in ["skills_tech", "skills_soft"]:
        if col in df.columns:
            df = df.with_columns(pl.col(col).list.join(", "))

    if "nivel" in df.columns:
        df = df.with_columns(pl.col("nivel").cast(pl.Utf8))

    for col in COLUMNS_NEEDED:
        if col not in df.columns:
            df = df.with_columns(pl.lit(None).alias(col))

    return df.select(COLUMNS_NEEDED)

def upsert_chunk(session: Session, records: list[dict]) -> int:
    if not records:
        return 0

    stmt = pg_insert(Vaga).values(records)
    update_cols = {
        col.name: stmt.excluded[col.name]
        for col in Vaga.__table__.columns
        if col.name != "vaga_id"
    }

    upsert_stmt = stmt.on_conflict_do_update(
        index_elements=["vaga_id"],
        set_=update_cols,
    )
    session.execute(upsert_stmt)
    return len(records)

def sync_data(engine, df: pl.DataFrame) -> None:
    total_rows = df.height
    if total_rows == 0:
        logger.info("Nenhuma vaga para sincronizar!")
        return

    logger.info(f"Iniciando UPSERT de {total_rows} vagas em chunks de {CHUNK_SIZE}")

    with Session(engine) as session:
        total_synced = 0
        for i in range(0, total_rows, CHUNK_SIZE):
            chunk_df = df.slice(i, CHUNK_SIZE)
            records = chunk_df.to_dicts()

            count = upsert_chunk(session, records)
            total_synced += count
            session.commit()

            logger.info(f"  Chunk {i // CHUNK_SIZE + 1}: {total_synced}/{total_rows} processadas")

    logger.info(f"UPSERT concluido: {total_synced} vagas sincronizadas.")


def expire_inactive_jobs(engine, retention_days: int = RETENTION_DAYS) -> int:
    cutoff = datetime.combine(date.today() - timedelta(days=retention_days), time.min)
    with engine.begin() as connection:
        result = connection.execute(
            text(
                """
                DELETE FROM vagas
                WHERE data_expiracao < CURRENT_DATE
                   OR (data_publicacao IS NOT NULL AND data_publicacao < :cutoff)
                   OR fonte IS NULL
                   OR fonte <> 'gupy'
                """
            ),
            {"cutoff": cutoff},
        )
    logger.info(
        "Vagas removidas do Neon (expiradas, com mais de %s dias ou fora da Gupy): %s",
        retention_days,
        result.rowcount,
    )
    return result.rowcount


def vacuum_vagas(engine) -> None:
    """Reclaim disk space after deletions. VACUUM cannot run inside a transaction."""
    if engine.dialect.name != "postgresql":
        return
    with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as connection:
        connection.execute(text("VACUUM FULL vagas"))
    logger.info("VACUUM FULL concluido em vagas.")


def purge_stale_jobs(engine, retention_days: int = RETENTION_DAYS) -> int:
    removed = expire_inactive_jobs(engine, retention_days)
    if removed:
        vacuum_vagas(engine)
    return removed

def create_search_index(engine) -> None:
    index_sql = text("""
        CREATE INDEX IF NOT EXISTS idx_vagas_busca_stored
        ON vagas
        USING GIN(ts_vector);
    """)
    logger.info("Verificando indice GIN na coluna ts_vector...")
    with engine.connect() as conn:
        conn.execute(index_sql)
        conn.commit()

def add_missing_columns(engine) -> None:
    columns_to_add = [
        ("fonte", "TEXT"),
        ("skills_soft", "TEXT"),
        ("is_tech", "BOOLEAN"),
        ("data_publicacao", "TIMESTAMP"),
        ("data_expiracao", "DATE"),
    ]
    with engine.begin() as connection:
        for col_name, col_type in columns_to_add:
            connection.execute(text(f"ALTER TABLE vagas ADD COLUMN IF NOT EXISTS {col_name} {col_type};"))

        connection.execute(text(
            """
            UPDATE vagas
            SET data_expiracao = CASE
                WHEN data_publicacao IS NULL THEN COALESCE(data_expiracao, CURRENT_DATE)
                WHEN data_expiracao IS NULL THEN data_publicacao::date + 7
                ELSE LEAST(data_expiracao, data_publicacao::date + 7)
            END
            WHERE data_expiracao IS NULL
               OR (data_publicacao IS NOT NULL AND data_expiracao > data_publicacao::date + 7)
            """
        ))
        connection.execute(text(
            "ALTER TABLE vagas ADD COLUMN IF NOT EXISTS ts_vector tsvector GENERATED ALWAYS AS "
            "(setweight(to_tsvector('portuguese', titulo), 'A') || "
            "setweight(to_tsvector('portuguese', descricao_limpa), 'B')) STORED;"
        ))
    logger.info("Schema verificado; expiração limitada a sete dias e ts_vector disponível.")

def main():
    logger.info("=" * 60)
    logger.info("SYNC TO NEON - Inicio")
    logger.info("=" * 60)

    engine = get_engine()

    logger.info("Garantindo estrutura da tabela 'vagas'...")
    Base.metadata.create_all(engine)
    add_missing_columns(engine)

    df = load_dim_vagas()
    if df is None:
        logger.warning("Sem dados Gold; executando apenas a limpeza do Neon.")
        purge_stale_jobs(engine)
        logger.info("SYNC TO NEON - Concluido sem UPSERT")
        return

    logger.info(f"Total de registros carregados: {df.height}")

    df = prepare_dataframe(df)

    sync_data(engine, df)
    purge_stale_jobs(engine)
    create_search_index(engine)

    logger.info("=" * 60)
    logger.info("SYNC TO NEON - Concluido")
    logger.info("=" * 60)

if __name__ == "__main__":
    main()