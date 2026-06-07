import asyncio
import aiohttp
import time
import random
from collections import defaultdict
from typing import Dict, List
import json

BASE_URL = "http://localhost:8000"

class CDN_test:
    def __init__(self):
        self.results = defaultdict(dict)
        self.session = None

    async def setup(self):
        self.session = aiohttp.ClientSession()

    async def teardown(self):
        if self.session:
            await self.session.close()

    async def health_check(self):
        try:
            async with self.session.get(f"{BASE_URL}/health") as response:
                server_is_alive = response.status == 200
                return server_is_alive
        except Exception:
            return False

    async def create_content(self, filename: str, content_type: str = "image") -> int:
        payload = {
            "filename": filename,
            "content_type": content_type,
            "size_kb": random.randint(50, 500),
            "origin_url": f"https://origin.example.com/{filename}"
        }
        async with self.session.post(f"{BASE_URL}/content", json=payload) as resp:
            if resp.status == 200:
                data = await resp.json()
                return data.get("id")
        return None

    async def get_content(self, content_id: int):
        async with self.session.get(f"{BASE_URL}/content/{content_id}") as resp:
            return resp.status == 200

    async def get_content_protected(self, content_id: int):
        async with self.session.get(f"{BASE_URL}/content/{content_id}/protected") as resp:
            return resp.status == 200

    async def get_metrics(self) -> Dict:
        async with self.session.get(f"{BASE_URL}/metrics/cache") as resp:
            if resp.status == 200:
                return await resp.json()
        return {}

    async def reset_metrics(self):
        async with self.session.post(f"{BASE_URL}/metrics/reset") as resp:
            return resp.status == 200

    async def flush_cache(self):
        async with self.session.post(f"{BASE_URL}/cache/flush") as resp:
            return resp.status == 200

    async def test_1(self):
        print("\nТестування гіпотези 1:")

        await self.reset_metrics()

        content_ids = []
        for i in range(10):
            cid = await self.create_content(f"test_h1_{i}.jpg")
            if cid:
                content_ids.append(cid)

        print(f"  Створено {len(content_ids)} елементів")

        for iteration in range(5):
            for cid in content_ids[:5]:
                success = await self.get_content(cid)
                if not success:
                    print(f"  warning: запит #{iteration} для {cid} не вдалась")

        await asyncio.sleep(0.5)
        metrics = await self.get_metrics()
        hit_ratio = metrics.get("hit_ratio", 0)

        print(f"  Коефіцієнт влучань (Hit Ratio): {hit_ratio:.1f}%")
        print(f"  Результат: {'Підтверджена гіпотеза' if hit_ratio > 50 else 'Не підтверджена гіпотеза'}")

        self.results["hypothesis_1"] = {"hit_ratio": hit_ratio, "status": hit_ratio > 50}

    async def test_2(self):
        print("\nТестування гіпотези 2:")

        await self.flush_cache()
        await self.reset_metrics()
        print("  Кеш і метрики очищено")

        cid = await self.create_content(f"test_h2_thundering_{int(time.time())}.jpg")
        if not cid:
            print("  fail: не можна створити контент")
            return

        async with self.session.delete(f"{BASE_URL}/cache/content:{cid}") as resp:
            await resp.text()

        print("  Запускаємо 100 одночасних запитів")
        tasks = [self.get_content_protected(cid) for _ in range(100)]
        results = await asyncio.gather(*tasks)

        success_count = sum(1 for r in results if r)

        metrics = await self.get_metrics()
        db_calls = metrics.get("db_calls", 0)
        hit_ratio = metrics.get("hit_ratio", 0)

        print(f"\n  Результати:")
        print(f"    Одночасних запитів: 100")
        print(f"    Успішних запитів: {success_count}")
        print(f"    Звернень до БД: {db_calls}")
        print(f"    Коефіцієнт влучань (Hit Ratio): {hit_ratio:.1f}%")
        print(f"    Деталі: кількість влучань={metrics.get('hits')}, кількість промахів={metrics.get('misses')}")

        status = success_count == 100 and db_calls <= 1

        print(f"    Тест: {'Підтверджена гіпотеза' if status else 'Не підтверджена гіпотеза'}")

        self.results["hypothesis_2"] = {
            "concurrent_success": success_count,
            "db_calls": db_calls,
            "status": status
        }

    async def test_3(self):
        print("\nТестування гіпотези 3:")

        await self.reset_metrics()

        content_ids = []
        for i in range(20):
            cid = await self.create_content(f"test_h3_zipf_{i}.jpg")
            if cid:
                content_ids.append(cid)

        print(f"  Створено {len(content_ids)} елементів")

        requests = []
        for i in range(500):
            if random.random() < 0.8:
                idx = min(int(random.expovariate(0.1)), len(content_ids)-1)
                requests.append(("GET", content_ids[idx]))
            else:
                requests.append(("PUT", await self.create_content(f"new_h3_{i}.jpg")))

        for req_type, cid in requests:
            if req_type == "GET" and cid:
                await self.get_content(cid)

        metrics = await self.get_metrics()
        hit_ratio = metrics.get("hit_ratio", 0)

        print(f"  Всього запитів: {len(requests)}")
        print(f"  Коефіцієнт влучань (Hit Ratio): {hit_ratio:.1f}%")
        print(f"  Результат: {'Підтверджена гіпотеза' if hit_ratio > 70 else 'Частково підтверджена гіпотеза'}")

        self.results["hypothesis_3"] = {"hit_ratio": hit_ratio, "status": hit_ratio > 70}

    async def test_4(self):
        print("\nТестування гіпотези 4:")
        await self.reset_metrics()

        content_ids = []
        for i in range(10):
            cid = await self.create_content(f"write_heavy_base_{i}.jpg")
            if cid:
                content_ids.append(cid)

        print(f"  Створено базовий контент: {len(content_ids)}")

        for iteration in range(100):
            for cid in content_ids:
                payload = {
                    "size_kb": random.randint(50, 500),
                    "origin_url": f"https://origin.example.com/updated_{iteration}"
                }
                async with self.session.put(f"{BASE_URL}/content/{cid}", json=payload) as resp:
                    if resp.status != 200:
                        print(f"  warning: PUT failed with status {resp.status}")
                await asyncio.sleep(0.01)

            for cid in content_ids:
                await self.get_content(cid)
                await asyncio.sleep(0.01)

        metrics = await self.get_metrics()
        hit_ratio = metrics.get("hit_ratio", 0)

        print(f"  100 ітерацій оновлення і читання виконуємо")
        print(f"  Коефіцієнт влучань (Hit Ratio): {hit_ratio:.2%}")
        expected_low = hit_ratio < 40
        print(f"  Результат: {'Підтверджена гіпотеза' if expected_low else 'Частково підтверджена'}")

        self.results["hypothesis_4"] = {"hit_ratio": hit_ratio, "status": expected_low}

    async def test_5(self):
        print("\nТестування гіпотези 5:")

        print("\n  Без кешу (нові елементи):")
        cold_ids = []
        for i in range(10):
            cid = await self.create_content(f"test5_cold_{random.randint(1000, 9999)}_{i}.jpg")
            if cid:
                cold_ids.append(cid)

        await self.reset_metrics()
        start = time.time()
        for cid in cold_ids:
            await self.get_content(cid)
        cold_time = time.time() - start

        metrics_cold = await self.get_metrics()
        hit_ratio_cold = metrics_cold.get("hit_ratio", 0)

        print(f"    10 запитів: {cold_time:.3f}s ({cold_time/10*1000:.1f}ms на запит)")
        print(f"    Коефіцієнт влучань (Hit Ratio): {hit_ratio_cold:.1f}%")

        print("\n  З кешем (повторні запити):")
        await asyncio.sleep(0.5)

        await self.reset_metrics()
        for cid in cold_ids:
            await self.get_content(cid)

        await self.reset_metrics()
        start = time.time()
        for cid in cold_ids:
            await self.get_content(cid)
        hot_time = time.time() - start

        metrics_hot = await self.get_metrics()
        hit_ratio_hot = metrics_hot.get("hit_ratio", 0)

        print(f"    10 запитів: {hot_time:.3f}s ({hot_time/10*1000:.1f}ms на запит)")
        print(f"    Коефіцієнт влучань (Hit Ratio): {hit_ratio_hot:.1f}%")

        print(f"\n  Результати:")
        print(f"     Коефіцієнт влучань (Hit Ratio) при повторних запитах: {hit_ratio_hot:.1f}%")

        status = hit_ratio_hot > 80
        print(f"\n  Результат: {'Підтверджена гіпотеза' if status else 'Не підтверджена гіпотеза'}")

        self.results["hypothesis_5"] = {
            "hit_ratio_cold": hit_ratio_cold,
            "hit_ratio_hot": hit_ratio_hot,
            "status": status
        }

    async def run_tests(self):
        print("\nТестування CDN кешу")

        if not await self.health_check():
            print("  error: api не доступна")
            return

        print("  api доступна")

        try:
            await self.test_1()
            await self.test_2()
            await self.test_3()
            await self.test_4()
            await self.test_5()
        except Exception as e:
            print(f"  error: {e}")

        print("\nРезультати")

        for hypothesis, result in self.results.items():
            status = "Підтверджена гіпотеза" if result.get("status", False) else "Не підтверджена гіпотеза"
            print(f"  {hypothesis}: {status}")

async def main():
    suite = CDN_test()
    await suite.setup()
    try:
        await suite.run_tests()
    finally:
        await suite.teardown()

if __name__ == "__main__":
    asyncio.run(main())
