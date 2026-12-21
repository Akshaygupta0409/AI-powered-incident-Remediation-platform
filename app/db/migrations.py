import logging
from pathlib import Path

from psycopg import AsyncConnection


logger = logging.getLogger(__name__)
MIGRATIONS_DIR = Path(__file__).with_name("migrations")


async def apply_migrations(connection: AsyncConnection) -> None:
    """Apply the versioned SQL migrations before the consumer processes alerts."""

    async with connection.transaction():
        # Only one worker may change the schema at a time. PostgreSQL releases
        # this lock automatically when the transaction completes or fails.
        await connection.execute("SELECT pg_advisory_xact_lock(15429301)")
        await connection.execute(
            """
            CREATE TABLE IF NOT EXISTS schema_migrations (
                version TEXT PRIMARY KEY,
                applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )

        cursor = await connection.execute("SELECT version FROM schema_migrations")
        applied_versions = {row[0] for row in await cursor.fetchall()}

        # The database records which migrations succeeded. A restart applies
        # only new files and a failed migration rolls back with its version row.
        for migration in sorted(MIGRATIONS_DIR.glob("*.sql")):
            if migration.name in applied_versions:
                continue

            await connection.execute(migration.read_text(encoding="utf-8"))
            await connection.execute(
                "INSERT INTO schema_migrations (version) VALUES (%s)",
                (migration.name,),
            )
            logger.info("Applied incident database migration %s", migration.name)
