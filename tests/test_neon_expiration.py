from datetime import date, datetime, time, timedelta

from sqlalchemy import create_engine, text

from scripts.sync_to_neon import RETENTION_DAYS, purge_stale_jobs, vacuum_vagas


def _published_days_ago(days: int) -> datetime:
    return datetime.combine(date.today() - timedelta(days=days), time(hour=12))


def test_expired_or_old_jobs_are_deleted_but_recent_jobs_remain():
    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(
            text(
                "CREATE TABLE vagas ("
                "vaga_id TEXT PRIMARY KEY, "
                "fonte TEXT, "
                "data_expiracao DATE, "
                "data_publicacao TIMESTAMP)"
            )
        )
        connection.execute(
            text(
                "INSERT INTO vagas (vaga_id, fonte, data_expiracao, data_publicacao) "
                "VALUES (:id, :source, :expires, :published)"
            ),
            [
                {
                    "id": "expired",
                    "source": "gupy",
                    "expires": date.today() - timedelta(days=1),
                    "published": _published_days_ago(2),
                },
                {
                    "id": "expires-today",
                    "source": "gupy",
                    "expires": date.today(),
                    "published": _published_days_ago(2),
                },
                {
                    "id": "active",
                    "source": "gupy",
                    "expires": date.today() + timedelta(days=7),
                    "published": _published_days_ago(2),
                },
                {
                    "id": "old-published",
                    "source": "gupy",
                    "expires": date.today() + timedelta(days=30),
                    "published": _published_days_ago(RETENTION_DAYS + 1),
                },
                {
                    "id": "on-retention-edge",
                    "source": "gupy",
                    "expires": date.today() + timedelta(days=30),
                    "published": _published_days_ago(RETENTION_DAYS),
                },
                {
                    "id": "no-publication-date",
                    "source": "gupy",
                    "expires": date.today() + timedelta(days=30),
                    "published": None,
                },
                {
                    "id": "linkedin-recent",
                    "source": "linkedin",
                    "expires": date.today() + timedelta(days=30),
                    "published": _published_days_ago(2),
                },
            ],
        )

    assert purge_stale_jobs(engine) == 3
    vacuum_vagas(engine)

    with engine.connect() as connection:
        remaining = connection.execute(
            text("SELECT vaga_id FROM vagas ORDER BY vaga_id")
        ).scalars().all()
    assert remaining == [
        "active",
        "expires-today",
        "no-publication-date",
        "on-retention-edge",
    ]
