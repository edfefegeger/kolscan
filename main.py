import asyncio
import logging
import os
from datetime import datetime, timedelta
from typing import List, Dict
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from apify_client import ApifyClient
from dotenv import load_dotenv
import uvicorn
import requests

# === Load env ===
load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

APIFY_API_TOKEN = os.getenv("APIFY_API_TOKEN")
APIFY_ACTOR_ID = os.getenv("APIFY_ACTOR_ID")
CHAIN = os.getenv("CHAIN", "bsc")
PERIOD = os.getenv("PERIOD", "all")
APP_HOST = os.getenv("APP_HOST", "0.0.0.0")
APP_PORT = int(os.getenv("APP_PORT", 8000))
APP_RELOAD = os.getenv("APP_RELOAD", "True").lower() == "true"

if not APIFY_API_TOKEN or not APIFY_ACTOR_ID:
    logger.error("❌ APIFY_API_TOKEN or APIFY_ACTOR_ID missing")
    raise SystemExit("Add required variables to .env")

WALLET_ADDRESSES = [
"0x7e8fb0392542812476d9f2d0d71c01d1fa0776c5",
"0x993d7cd5067d4507b59af0020a64692a4442e2bc",
"0xa4f1d968c7b2580efe01cfff3e9c627060618cd0",
"0x7d9471511a6c027e978adaf02014c3d2f40a0571",
"0x176e6378b7c9010f0456bee76ce3039d36dc37c8",
"0x7e8fb0392542812476d9f2d0d71c01d1fa0776c5",
"0x7a2363a401b2340c7941dd2eeff0196a5078d2e6",
"0xa3d297423b17a3894dddd582dc41ff20e237ab75",
"0x664d6645a04be9e27a8b33088f85025f29d45dc1",
"0xa7d4ffc4eca3c71af150ce302560a9d04a1d2b9f",
"0xa4de109e414acedf0a40c6937515740ef7761919",
"0xb4829baf3c6d92c943425feb493e40bf7f0100d8",
"0x44d1cf677ba8ce96bfa398e6cabce5aea891566f",
"0x7592ca1ad468ddac5a97a5625c1c55e36338f786",
"0x07cdaf0140c60a0c34681065abf49bb8d85b8cbe",
"0xe3728fd0ca12381787a05755889bf88950eba3cd",
"0x6df7f71f8c9786dcbb127bb957e3ec9695d7a66e",
"0xf78b066050e00fdb9b980e265aa9f317ef4b947c",
"0xf10ba5ab6d29818d387b5af3faf8e10502754988",
"0x4e250b99a507ef8ef00c070cfbc719cfb4387a74",
"0x0a6ae2a16564109cefc178f6df7d98dd60cb6d5c",
"0x077b9981bc8a2ca417cea41861111da63266988b",
"0xbc2255fb3746403cf1858a69cdabd2e9be77c538",
"0x9ba457f105bffac35d67138fecb32a86428c02a2",
"0x52c9357020a67ba1e39a583c582988ca7b9f2cc4",
"0xeff07c10eca0575ffa021601c138152efbe9657d",
"0x9897b49174dc565730ef1d116d80081574ccb3ec",
"0xd41feaa24dede516a501862cf1f376defb811772",
"0x6f20ab4899817c8d9228b0978d4fdbebb8ceaeec",
"0xde1430d9116b17c09bc16281140eb60995858f6b",
"0x4e0cdf71d301133a896f33fdb726ded87fbc68d3",
"0xf200ca045110621d3ea98394ae8b7c0467ef7110",
"0x3475831749ea6c9992e638d01427453b9cc83a12",
"0x4358cc14888517451baa0b84469221a3feef85cc",
"0xb9ff27372bedd2515c20515bb7d89d0ec962e0e8",
"0x7f3fb054e59bc0ceaca7c13423a66565795128c7",
"0x52616daf9dc68468506a84f9b5c11079e21d7b4c",
"0xe8ba9e9fb14fe380cda3bb098cb573301fdbbcda",
"0xa8fcc482f8e04a0d9c4e11f18fee714f48eda4b4",
"0x5afe6b5b52ce166359db16001e4d801f9f34f125",
"0xa18309eaa80f271738ea2de6578006ddffaf9dab",
"0xeb89055e16ae1c1e42ad6770a7344ff5c7b4f31d",
"0x2b739e4acd1b53132be487d57bbd71b7e8768057",
"0x695b065ddf17ca69f4b1b77f1a0680cd438f1970",
"0xf54f69832ac99e66e29caf854aa972388b3c25bd",
"0x558e254c1399766bddbabe6a5b3d44ccf627dbc4",
"0xfcfc3cd8cc507d73619221629131f209bff937b6",
"0x77a692e79fff538aa4c4101aefdbc8f724b4f54f",
"0x4df495b783a9e849eebbe431d881d43a26f0f686",
"0xf100af33f90445d1d482fb63df3f6cdb475eeb0f",
"0x0f84d2da979180394fbf9c4499febd0f602a6767",
"0x666a01ef0f1888ee1e94ee9ab34f4714c21beeea",
"0x9f12f27e9d64ed061fec82d61b46702189f529d4",
"0xa0b2759802f050bed231a7cc109bb2afe9f6078e",
"0x2364a0fbbb1c8d063daf1adce136b9f5fb3d7eb8",
"0x00567d0e8187ee3ae5ea55b531fd436266b15d9e",
"0xb131e3f2d756183432a0b892523cc4c886f6f914",
"0x4959ad9145030d5a2f3cce66ca4da8b3d35dbe1d",
"0x8aab2decdccfa5f2bd4f5bf6545ded7ceab11c49",
"0x928743e2b2edff9d87b570b2db0928074785ac38",
"0x1bbd23f857be358643365e268556691f89c48e00",
"0xe45966b2b3b7868c07db92016188ffa86356053e",
"0x8f6d0f905e3db36349474334b530e1ad6a0bb330",
"0x7551fd7a88afd941ddcc0a4f1cb62cf85afdae61",
"0x0314e136b60931c443d352eb083af26c04db3f12",
"0x72bb99200a89e608658a9032aad5aef6a41dd46f",
"0x06d90948fde68893600ee352a4e8d440731c6547",
"0x9dbfded199ee3a6b291c223e65f97d387156aada",
"0xeb1222a0c07d4e62b0235d8b4b3e7e617d259be2",
"0x914b6cd608bfb6dce32c4629096d4961a448b1d3",
"0xedc7c552077bbe04f61a52c9d17bce85154f1fc4",
"0x979c9b3c6d9b370209b9c771d6b34ff091698364",
"0x9debaf794213659d12b289653588f1339c11e209",
"0xcc264070a633591502f16a19ecffb4851ba2c2d7",
"0x819ac645ff9bdda7fd6f1fdf8dabc584c88578a6",
"0x592ba6876b70f795ec14601c69a03e5ea2268f50",
"0x41ccc209d3ba4e81ef0c1fcb6d191127fb5b42f5",
"0x13c0e0590412fcf5b9adcde9178d5c0bdd19a550",
"0x2048924b957edb87084c57ec0d38437e3330521a",
"0xd4229d8166dbaa45689589d59fa968abc840b20f",
"0x3d06315c94ac30b6061c91caf748fc2db04a89f4",
"0x3e57efef507b4db7acfa2ee79ceca6b19e18d106",
"0x492cba689a5560e98008c4d032a139f5c0d1ff6e",
"0x4b10707123c79f6e99be486dcd95d60323988d76",
"0x07cca5374b11c668e0f424b7ed6d68c768721d3d",
"0x567469503dbe791e2676e838cd39c115feb34e60",
"0x7b9761145ef55f33dfcd514f1e20f5313da978af",
"0x5b15c5cd7caeb8df8d7c2e49e449f4b0fd5660c5",
"0xdbcab9fb33375cfa6fa1a1c4982e740f2d1fb979",
"0xb5b731f340554b672f686ca8459d55ced5e5bda4",
"0x5250dbcf6ac11c4c2cbd8dcaf5a6d019f3268ea8",
"0x2f84ebb2f7f8edcf8e83a75a12f32bd8d99de3e0",
"0x3a8f9f86b0a23185853d70472b0068220d9b44db",
"0xd03353d8a531a7b05509f35fadef3e042188bdb5",
"0x7325f5ba83cf8942b3941d874bf1aac13f0d5108",
"0xc1a3f323b26aff63bb18db0f61b49324e2583d5c"
"0x86e0f0ea0d345d852f5918893924d61c18e6e766",
"0x3f85a5d2e0c6a0585c31229a325247c0ef07bc18",
"0xf6dc9b733594900bf3e4b2d5c874f7b4b0705569",
"0x7b57192eccd676107ef9fd2e0ab0815e596cbf98",
"0xc40644aa6e0dcb974109bacad3c6215a22ca9470",
]

# === Data models ===
class WalletStats(BaseModel):
    wallet_address: str
    twitter_username: str | None = None
    avatar: str | None = None
    pnl_1d: float | None = None
    pnl_7d: float | None = None
    pnl_30d: float | None = None
    last_updated: datetime

class WalletStatsResponse(BaseModel):
    wallets: List[WalletStats]
    total_count: int
    last_updated: datetime

# === FastAPI app ===
app = FastAPI(title="Wallet Stats API", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# === Cache ===
CACHE = {"wallets": None, "last_update": None, "is_loading": False}
CACHE_TTL = timedelta(minutes=60)

# === Хранилище последних сделок (FIFO) ===
TRADE_HISTORY: List[Dict] = []
MAX_TRADES = 20

# === Мапинг кошельков к Twitter данным (можно добавить в .env или БД) ===
WALLET_TO_TWITTER = {
    "0x7e8fb0392542812476d9f2d0d71c01d1fa0776c5": {
        "username": "SuperL9",
        "avatar": "https://i.postimg.cc/HkXRHh62/9l-Egl8-Qh-400x400.jpg"
    },
    # Добавьте остальные кошельки здесь
}

# === Apify fetch function ===
async def fetch_wallet_stats_from_apify(wallet_addresses: List[str], chain: str, period: str) -> List[Dict]:
    def run_actor_sync():
        client = ApifyClient(APIFY_API_TOKEN)
        run_input = {
            "walletAddresses": wallet_addresses,
            "chain": chain,
            "period": period,
            "proxyConfiguration": {"useApifyProxy": True, "apifyProxyGroups": []},
        }
        logger.info(f"🚀 Running actor {APIFY_ACTOR_ID}")
        run = client.actor(APIFY_ACTOR_ID).call(run_input=run_input)
        if not run or "defaultDatasetId" not in run:
            return []
        return list(client.dataset(run["defaultDatasetId"]).iterate_items())

    try:
        results = await asyncio.to_thread(run_actor_sync)
        return results
    except Exception as e:
        logger.error(f"Error running Apify actor: {e}")
        return []

# === Функция обновления кэша ===
async def update_wallet_cache():
    """Обновляет кэш кошельков"""
    if CACHE["is_loading"]:
        logger.info("⏳ Cache update already in progress, skipping...")
        return
    
    CACHE["is_loading"] = True
    logger.info("🔄 Updating wallet cache...")
    
    try:
        results = await fetch_wallet_stats_from_apify(WALLET_ADDRESSES, CHAIN, PERIOD)
        
        if not results:
            logger.warning("⚠️ No results from Apify, keeping old cache")
            return

        wallets = []
        for item in results:
            wallets.append(WalletStats(
                wallet_address=item.get("wallet_address"),
                twitter_username=item.get("twitter_username"),
                avatar=item.get("avatar"),
                pnl_1d=float(item.get("realized_profit_1d", 0)) if item.get("pnl_1d") else None,
                pnl_7d=float(item.get("realized_profit_7d", 0)) if item.get("pnl_7d") else None,
                pnl_30d=float(item.get("realized_profit_30d", 0)) if item.get("pnl_30d") else None,
                last_updated=datetime.utcnow()
            ))

        response = WalletStatsResponse(wallets=wallets, total_count=len(wallets), last_updated=datetime.utcnow())
        CACHE["wallets"] = response
        CACHE["last_update"] = datetime.utcnow()
        logger.info(f"✅ Cache updated with {len(wallets)} wallets")
    
    finally:
        CACHE["is_loading"] = False

# === Фоновая задача обновления кэша ===
async def background_cache_updater():
    """Периодически обновляет кэш каждые 60 минут"""
    # Первый запуск сразу после старта сервера
    await asyncio.sleep(2)  # даём серверу 2 секунды запуститься
    await update_wallet_cache()
    
    # Затем обновляем каждые 60 минут
    while True:
        await asyncio.sleep(3600)  # 60 минут
        try:
            await update_wallet_cache()
        except Exception as e:
            logger.error(f"❌ Background cache update failed: {e}")

# === Startup event: запускаем фоновое обновление БЕЗ блокировки ===
@app.on_event("startup")
async def startup_event():
    logger.info("🚀 Server starting... Cache will load in background")
    # Запускаем фоновое обновление БЕЗ await (не блокируем старт)
    asyncio.create_task(background_cache_updater())
    logger.info("✅ Server ready! Cache loading in progress...")

# === Endpoint 1: wallets with caching ===
@app.get("/api/wallets", response_model=WalletStatsResponse)
async def get_all_wallets():
    """Возвращает данные из кэша (всегда быстро)"""
    if CACHE["wallets"] is None:
        if CACHE["is_loading"]:
            raise HTTPException(
                status_code=503, 
                detail="Cache is loading for the first time. Please retry in 10-30 seconds."
            )
        else:
            # Запускаем обновление, если оно ещё не началось
            asyncio.create_task(update_wallet_cache())
            raise HTTPException(
                status_code=503, 
                detail="Cache initialization started. Please retry in 10-30 seconds."
            )
    
    logger.info("♻️ Returning cached wallet data")
    return CACHE["wallets"]

# === Endpoint 2: Cielo feed ===
@app.get("/api/feed")
async def get_feed(wallet: str = Query(..., description="Wallet address")):
    url = f"https://feed-api.cielo.finance/api/v1/feed?wallet={wallet}&limit=1&chains="
    headers = {"accept": "application/json", "X-API-KEY": "57629a00-ff03-473a-a5ba-8a39eafa0f64"}

    try:
        response = requests.get(url, headers=headers, timeout=10)
        response.raise_for_status()
        data = response.json()
        result = []
        for item in data.get("data", {}).get("items", []):
            tx = {
                "wallet": item.get("wallet"),
                "tx_id": item.get("tx_hash"),
                "buy_amount": item.get("token0_amount_usd"),
                "token": item.get("token0_symbol"),
                "name": item.get("token0_name"),
            }
            result.append(tx)
        return {"status": "ok", "wallet": wallet, "transactions": result}
    except requests.RequestException as e:
        return {"status": "error", "message": str(e)}

def add_trade_to_history(trades: List[Dict]):
    """Добавляет новые сделки в начало и ограничивает длину списка"""
    global TRADE_HISTORY
    for trade in trades:
        if not any(t.get("tx_id") == trade.get("tx_id") for t in TRADE_HISTORY):
            # Обогащаем данными из WALLET_TO_TWITTER
            wallet_info = WALLET_TO_TWITTER.get(trade.get("wallet", "").lower(), {})
            trade["twitter_username"] = wallet_info.get("username")
            trade["avatar"] = wallet_info.get("avatar")
            TRADE_HISTORY.insert(0, trade)
    
    if len(TRADE_HISTORY) > MAX_TRADES:
        TRADE_HISTORY = TRADE_HISTORY[:MAX_TRADES]

# === Endpoint 3: обновляем фид и возвращаем историю ===
@app.get("/api/live")
async def get_live_feed():
    """Возвращает последние 20 сделок"""
    return {"status": "ok", "trades": TRADE_HISTORY}

# === Endpoint 4: обновляем сделки из Cielo (для всех кошельков) ===
@app.post("/api/update_feed")
async def update_feed():
    """Обновляет сделки по всем кошелькам из WALLET_ADDRESSES"""
    headers = {
        "accept": "application/json",
        "X-API-KEY": "",
    }

    new_trades = []
    for wallet in WALLET_ADDRESSES:
        url = f"https://feed-api.cielo.finance/api/v1/feed?wallet={wallet}&limit=1&chains="
        try:
            response = requests.get(url, headers=headers, timeout=10)
            response.raise_for_status()
            data = response.json()
            for item in data.get("data", {}).get("items", []):
                tx = {
                    "wallet": item.get("wallet"),
                    "tx_id": item.get("tx_hash"),
                    "buy_amount": item.get("token0_amount_usd"),
                    "token": item.get("token0_symbol"),
                    "name": item.get("token0_name"),
                    "timestamp": datetime.utcnow().isoformat(),
                }
                new_trades.append(tx)
        except requests.RequestException as e:
            logger.warning(f"⚠️ Feed fetch failed for {wallet}: {e}")

    if new_trades:
        add_trade_to_history(new_trades)
        logger.info(f"✅ Added {len(new_trades)} new trades, total {len(TRADE_HISTORY)}")

    return {"status": "ok", "added": len(new_trades), "total": len(TRADE_HISTORY)}

if __name__ == "__main__":
    uvicorn.run("main:app", host=APP_HOST, port=APP_PORT, reload=APP_RELOAD, log_level="info")