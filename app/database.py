import asyncpg
import random
from typing import Optional, List, Dict

class Database:
    def __init__(self, dsn: str):
        self.dsn = dsn
        self.pool: Optional[asyncpg.Pool] = None
        self.content_types = {
            "image": {"weight": 0.60, "min_kb": 50, "max_kb": 500},
            "video": {"weight": 0.25, "min_kb": 1000, "max_kb": 50000},
            "script": {"weight": 0.10, "min_kb": 10, "max_kb": 100},
            "stylesheet": {"weight": 0.05, "min_kb": 5, "max_kb": 50},
        }

    async def connect(self) -> None:
        self.pool = await asyncpg.create_pool(self.dsn, min_size=5, max_size=20)
        await self._create_tables()

    async def disconnect(self) -> None:
        if self.pool:
            await self.pool.close()

    async def _create_tables(self) -> None:
        async with self.pool.acquire() as conn:
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS content (
                    id SERIAL PRIMARY KEY,
                    filename VARCHAR(255) NOT NULL,
                    content_type VARCHAR(50) NOT NULL,
                    size_kb INT NOT NULL,
                    origin_url VARCHAR(500) NOT NULL,
                    updated_at TIMESTAMP DEFAULT NOW()
                );
                CREATE INDEX IF NOT EXISTS idx_content_type ON content(content_type);
                CREATE INDEX IF NOT EXISTS idx_updated_at ON content(updated_at);
            """)

    def _generate_data(self, count: int) -> List[tuple]:
        types_list = []
        for ctype, cfg in self.content_types.items():
            count_for_type = int(count * cfg["weight"])
            types_list.extend([(ctype, cfg["min_kb"], cfg["max_kb"])] * count_for_type)

        random.shuffle(types_list)

        insert_data = []
        for i, (ctype, min_kb, max_kb) in enumerate(types_list):
            size_kb = random.randint(min_kb, max_kb)
            insert_data.append((f"{ctype}_{i:06d}", ctype, size_kb, f"https://origin.example.com/{ctype}/{i}"))
        return insert_data

    async def seed_data(self, count: int = 50000) -> None:
        async with self.pool.acquire() as conn:
            if await conn.fetchval("SELECT COUNT(*) FROM content") > 0:
                return
            insert_data = self._generate_data(count)
            await conn.executemany(
                "INSERT INTO content (filename, content_type, size_kb, origin_url) VALUES ($1, $2, $3, $4)",
                insert_data,
            )

    async def get_content(self, content_id: int) -> Optional[Dict]:
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT id, filename, content_type, size_kb, origin_url, updated_at FROM content WHERE id = $1",
                content_id,
            )
            return dict(row) if row else None

    async def create_content(self, filename: str, content_type: str, size_kb: int, origin_url: str) -> Dict:
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                "INSERT INTO content (filename, content_type, size_kb, origin_url) VALUES ($1, $2, $3, $4) RETURNING id, filename, content_type, size_kb, origin_url, updated_at",
                filename, content_type, size_kb, origin_url,
            )
            return dict(row)

    async def update_content(self, content_id: int, **kwargs) -> Optional[Dict]:
        fields = []
        values = [content_id]
        idx = 2

        for key, value in kwargs.items():
            if value is not None and key in ("size_kb", "origin_url"):
                fields.append(f"{key} = ${idx}")
                values.append(value)
                idx += 1

        if not fields:
            return await self.get_content(content_id)

        fields.append("updated_at = NOW()")
        query = f"UPDATE content SET {', '.join(fields)} WHERE id = $1 RETURNING id, filename, content_type, size_kb, origin_url, updated_at"

        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(query, *values)
            return dict(row) if row else None

    async def delete_content(self, content_id: int) -> bool:
        async with self.pool.acquire() as conn:
            result = await conn.execute("DELETE FROM content WHERE id = $1", content_id)
            return "DELETE 1" in result

    async def get_popular_ids(self, limit: int = 100) -> List[int]:
        async with self.pool.acquire() as conn:
            rows = await conn.fetch("SELECT id FROM content ORDER BY RANDOM() LIMIT $1", limit)
            return [row["id"] for row in rows]

    async def get_by_type(self, content_type: str) -> List[Dict]:
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT id, filename, content_type, size_kb, origin_url, updated_at FROM content WHERE content_type = $1",
                content_type,
            )
            return [dict(row) for row in rows]

    async def count(self) -> int:
        async with self.pool.acquire() as conn:
            return await conn.fetchval("SELECT COUNT(*) FROM content")
