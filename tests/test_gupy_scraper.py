from datetime import datetime
from src.bronze.gupy_scraper import validar_e_enriquecer, decidir_modo

def test_validar_e_enriquecer_valido():
    job_mock = {
        "id": "123",
        "name": "Engenheiro",
        "publishedDate": "2025-01-01T10:00:00Z"
    }

    resultado = validar_e_enriquecer(job_mock, modo="full", offset=0)

    assert resultado is not None
    assert "_horario_ingestao" in resultado
    assert "_partition_date" in resultado
    assert resultado["_source"] == "gupy"
    assert resultado["_modo"] == "full"
    assert resultado["_offset"] == 0
    assert resultado["_partition_date"] == datetime.now().date()

def test_validar_e_enriquecer_invalido():
    job_mock_sem_data = {
        "id": "123",
        "name": "Engenheiro"
    }

    assert validar_e_enriquecer(job_mock_sem_data, modo="full", offset=0) is None

    job_mock_data_invalida = {
        "id": "123",
        "name": "Engenheiro",
        "publishedDate": "data-invalida"
    }

    assert validar_e_enriquecer(job_mock_data_invalida, modo="full", offset=0) is None

def test_decidir_modo_com_e_sem_checkpoint():

    modo, data = decidir_modo("full", checkpoint={"ultima_data_publicacao": "2025-01-01"})
    assert modo == "full"
    assert data is None

    modo, data = decidir_modo("auto", checkpoint=None)
    assert modo == "full"
    assert data is None

    modo, data = decidir_modo("auto", checkpoint={"ultima_data_publicacao": "2025-01-01"})
    assert modo == "incremental"
    assert data == "2025-01-01"

def test_validar_e_enriquecer_coercao_e_limpeza():
    # Payload com ID numérico (deve ser convertido para string) e campo extra inesperado (deve ser removido)
    job_mock = {
        "id": 12345,  # int -> coerced to str
        "name": "Engenheiro de Dados",
        "publishedDate": "2025-01-01T10:00:00Z",
        "salario_invalido_extra": 15000,  # extra field -> ignored
        "companyId": 999
    }

    resultado = validar_e_enriquecer(job_mock, modo="full", offset=0)

    assert resultado is not None
    assert resultado["id"] == "12345"  # Validando coerção de tipo
    assert "salario_invalido_extra" not in resultado  # Validando remoção de campo extra
    assert resultado["companyId"] == 999

def test_validar_badges():
    # 1. Teste com badges sendo dicionário
    job_mock_dict_badges = {
        "id": "123",
        "name": "Engenheiro de Dados",
        "publishedDate": "2025-01-01T10:00:00Z",
        "badges": {"friendlyBadge": True, "isPWD": True, "someOther": False}
    }
    res_dict = validar_e_enriquecer(job_mock_dict_badges, modo="full", offset=0)
    assert res_dict is not None
    assert set(res_dict["badges"]) == {"friendlyBadge", "isPWD"}

    # 2. Teste com badges sendo lista
    job_mock_list_badges = {
        "id": "123",
        "name": "Engenheiro de Dados",
        "publishedDate": "2025-01-01T10:00:00Z",
        "badges": ["friendlyBadge", "isPWD"]
    }
    res_list = validar_e_enriquecer(job_mock_list_badges, modo="full", offset=0)
    assert res_list is not None
    assert res_list["badges"] == ["friendlyBadge", "isPWD"]

    # 3. Teste sem badges
    job_mock_no_badges = {
        "id": "123",
        "name": "Engenheiro de Dados",
        "publishedDate": "2025-01-01T10:00:00Z"
    }
    res_no = validar_e_enriquecer(job_mock_no_badges, modo="full", offset=0)
    assert res_no is not None
    assert res_no["badges"] == []


def _collect(tmp_path, monkeypatch, config, pages, checkpoint):
    import polars as pl
    import src.bronze.gupy_scraper as scraper

    monkeypatch.setattr(scraper, "BASE_DIR", tmp_path)
    monkeypatch.setattr(
        scraper.Config,
        "from_env",
        classmethod(lambda cls: config),
    )

    requested_offsets = []
    requested_limits = []

    def extract(session, api_url, offset, limit, timeout):
        requested_offsets.append(offset)
        requested_limits.append(limit)
        return pages.get(offset)

    monkeypatch.setattr(scraper, "extrair_vagas", extract)

    class Checkpoint:
        def __init__(self, *args, **kwargs):
            pass

        def carregar_checkpoint(self):
            return checkpoint

        def salvar_checkpoint(self, **kwargs):
            pass

    monkeypatch.setattr(scraper, "CheckpointManager", Checkpoint)
    scraper.coletar_vagas_bronze(modo="auto")
    ids = pl.read_delta(str(tmp_path / "bronze_delta" / "gupy"))["id"].to_list()
    return requested_offsets, requested_limits, ids


def _job(identifier, published="2026-10-09T10:00:00Z"):
    return {
        "id": identifier,
        "name": identifier,
        "publishedDate": published,
        "jobUrl": f"https://portal.gupy.io/job/{identifier}",
    }


def test_gupy_collects_all_pages_and_deduplicates_results(tmp_path, monkeypatch):
    import src.bronze.gupy_scraper as scraper

    config = scraper.Config(api_url="https://portal.gupy.io/api/job-search/jobs", sleep_ok=0, sleep_error=0, timeout=1)
    pages = {
        0: [_job("a"), _job("shared")],
        100: [_job("shared"), _job("b")],
        200: [],
    }

    offsets, limits, ids = _collect(tmp_path, monkeypatch, config, pages, checkpoint=None)

    assert offsets == [0, 100, 200]
    assert limits == [100, 100, 100]
    assert sorted(ids) == ["a", "b", "shared"]


def test_gupy_incremental_stops_after_consecutive_old_jobs(tmp_path, monkeypatch):
    import src.bronze.gupy_scraper as scraper

    config = scraper.Config(
        api_url="https://portal.gupy.io/api/job-search/jobs",
        sleep_ok=0,
        sleep_error=0,
        timeout=1,
        max_old_consecutive=3,
    )
    pages = {
        0: [
            _job("new", "2026-10-10T10:00:00Z"),
            _job("old-1", "2026-10-09T09:00:00Z"),
            _job("old-2", "2026-10-09T09:00:00Z"),
            _job("old-3", "2026-10-09T09:00:00Z"),
        ],
    }

    offsets, _, ids = _collect(
        tmp_path,
        monkeypatch,
        config,
        pages,
        checkpoint={"ultima_data_publicacao": "2026-10-09T10:00:00Z"},
    )

    assert offsets == [0]
    assert ids == ["new"]
