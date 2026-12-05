import os
import re
import socket
import time
from datetime import datetime, timezone
from contextlib import asynccontextmanager
import httpx
from fastapi import FastAPI, Header, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from apscheduler.schedulers.background import BackgroundScheduler

# --- CONFIGURACIÓN PRINCIPAL (XE1JMA) ---
APRS_SERVER = os.getenv("APRS_SERVER", "noam.aprs2.net")
APRS_PORT = int(os.getenv("APRS_PORT", "14580"))
LOGIN_CALLSIGN = os.getenv("LOGIN_CALLSIGN", "XE1JMA")
SOURCE_CALLSIGN = os.getenv("SOURCE_CALLSIGN", "XE1JMA-2")
APRS_PASSCODE = os.getenv("APRS_PASSCODE", "22444")
APP_PIN = os.getenv("APP_PIN", "2027")

WX_STATIONS = [
    {"name": "WX-CUERNA", "lat": 18.9242, "lon": -99.2216, "city": "Cuernavaca"},
    {"name": "WX-3MARIA", "lat": 19.0550, "lon": -99.2420, "city": "Tres Marias"},
    {"name": "WX-XOCHI",  "lat": 18.7811, "lon": -99.2308, "city": "Xochitepec"},
]

ACTIVE_ALERTS: dict[str, str] = {}
LAST_WX_RUN: str = "Iniciando..."

def format_aprs_coords(lat: float, lon: float) -> str:
    lat_dir = "N" if lat >= 0 else "S"
    lon_dir = "E" if lon >= 0 else "W"
    lat_abs, lon_abs = abs(lat), abs(lon)
    lat_deg = int(lat_abs)
    lat_min = (lat_abs - lat_deg) * 60
    lon_deg = int(lon_abs)
    lon_min = (lon_abs - lon_deg) * 60
    return f"{lat_deg:02d}{lat_min:05.2f}{lat_dir}/{lon_deg:03d}{lon_min:05.2f}{lon_dir}"

def send_to_aprs_is(packet: str) -> str:
    """Abre conexión TCP a noam.aprs2.net, autentica y transmite una trama APRS."""
    login_str = f"user {LOGIN_CALLSIGN.strip()} pass {APRS_PASSCODE.strip()} vers MorelosAPRS 1.2\r\n"
    full_packet = f"{packet.strip()}\r\n"
    
    with socket.create_connection((APRS_SERVER, APRS_PORT), timeout=10) as sock:
        time.sleep(0.3)
        sock.recv(1024)
        sock.sendall(login_str.encode("ascii"))
        time.sleep(0.6)
        auth_resp = sock.recv(1024).decode("utf-8", errors="ignore")
        if "unverified" in auth_resp.lower() or "invalid" in auth_resp.lower():
            raise RuntimeError(f"Error de autenticación APRS-IS ({APRS_SERVER}): {auth_resp.strip()}")
        sock.sendall(full_packet.encode("ascii", errors="ignore"))
        time.sleep(0.5)
    return auth_resp.strip()

def get_weather_data(lat: float, lon: float) -> dict:
    """Descarga datos actuales desde la URL oficial de la API de Open-Meteo."""
    headers = {"User-Agent": f"MorelosAPRS-WeatherStation/1.0 ({LOGIN_CALLSIGN})"}
    url = (
        f"https://open-meteo.com?"
        f"latitude={lat}&longitude={lon}"
        f"&current=temperature_2m,relative_humidity_2m,precipitation,"
        f"surface_pressure,wind_speed_10m,wind_direction_10m,wind_gusts_10m"
    )
    resp = httpx.get(url, headers=headers, timeout=15)
    if resp.status_code != 200 or not resp.text.strip():
        raise RuntimeError(f"Open-Meteo HTTP {resp.status_code}: {resp.text[:100]}")
    return resp.json().get("current", {})

def fetch_and_transmit_weather():
    """Consulta el clima y transmite los 3 boletines WX como Objetos APRS."""
    global LAST_WX_RUN
    print(f"[{datetime.now(timezone.utc)}] Ejecutando reporte meteorológico automático...")
    timestamp = datetime.now(timezone.utc).strftime("%d%H%Mz")
    success_count = 0
    
    for st in WX_STATIONS:
        try:
            data = get_weather_data(st["lat"], st["lon"])
            
            temp_f = int(round((data.get("temperature_2m", 20.0) * 9 / 5) + 32))
            wind_dir = int(round(data.get("wind_direction_10m", 0))) % 360
            wind_mph = int(round(data.get("wind_speed_10m", 0) * 0.621371))
            gust_mph = int(round(data.get("wind_gusts_10m", 0) * 0.621371))
            rain_1h = int(round(data.get("precipitation", 0) * 3.93701))
            humidity = int(round(data.get("relative_humidity_2m", 50)))
            hum_str = "00" if humidity >= 100 else f"{humidity:02d}"
            pressure = int(round(data.get("surface_pressure", 1013.0) * 10))
            
            obj_name = f"{st['name']:<9}"[:9]
            coords = format_aprs_coords(st["lat"], st["lon"])
            
            wx_payload = (
                f"c{wind_dir:03d}s{wind_mph:03d}g{gust_mph:03d}"
                f"t{temp_f:03d}r{rain_1h:03d}p000P000h{hum_str}b{pressure:05d}"
            )
            
            packet = f"{SOURCE_CALLSIGN}>APRS,TCPIP*:;{obj_name}*{timestamp}{coords}_{wx_payload} WX {st['city']}"
            send_to_aprs_is(packet)
            print(f"WX Transmitido OK: {packet}")
            success_count += 1
            time.sleep(3)
        except Exception as e:
            print(f"Error transmitiendo clima de {st['city']}: {e}")
    
    if success_count > 0:
        LAST_WX_RUN = f"{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')} ({success_count}/3 OK)"
    else:
        LAST_WX_RUN = f"Error en último intento ({datetime.now(timezone.utc).strftime('%H:%M UTC')})"

def rebroadcast_active_alerts():
    """Retransmite cada 10 minutos las alertas activas para que no desaparezcan del mapa."""
    if not ACTIVE_ALERTS:
        return
    print(f"[{datetime.now(timezone.utc)}] Retransmitiendo {len(ACTIVE_ALERTS)} alertas activas...")
    now_ts = datetime.now(timezone.utc).strftime("%d%H%Mz")
    for obj_name, pkt in list(ACTIVE_ALERTS.items()):
        try:
            updated_pkt = re.sub(r"\*\d{6}z", f"*{now_ts}", pkt, count=1)
            send_to_aprs_is(updated_pkt)
            print(f"Alerta retransmitida OK: {obj_name}")
            time.sleep(2)
        except Exception as e:
            print(f"Error retransmitiendo alerta {obj_name}: {e}")

scheduler = BackgroundScheduler(timezone="UTC")
scheduler.add_job(fetch_and_transmit_weather, "interval", minutes=15, next_run_time=datetime.now(timezone.utc), id="wx_job")
scheduler.add_job(rebroadcast_active_alerts, "interval", minutes=10, id="alerts_beacon_job")

@asynccontextmanager
async def lifespan(app: FastAPI):
    scheduler.start()
    yield
    scheduler.shutdown()

app = FastAPI(title="Puente APRS-IS XE1JMA-2", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

class PacketRequest(BaseModel):
    packet: str

@app.api_route("/ping", methods=["GET", "HEAD"])
def health_check():
    return {
        "status": "ok",
        "callsign": SOURCE_CALLSIGN,
        "server": APRS_SERVER,
        "last_wx_run": LAST_WX_RUN,
        "active_alerts_count": len(ACTIVE_ALERTS),
    }

@app.post("/api/transmit")
def transmit_alert(req: PacketRequest, x_app_pin: str = Header(default="")):
    if x_app_pin != APP_PIN:
        raise HTTPException(status_code=401, detail="PIN incorrecto")
    
    packet = req.packet.strip()
    if not packet.startswith(f"{SOURCE_CALLSIGN}>"):
        if ">" in packet:
            _, body = packet.split(">", 1)
            packet = f"{SOURCE_CALLSIGN}>{body}"
        else:
            packet = f"{SOURCE_CALLSIGN}>APRS,TCPIP*:{packet}"
            
    try:
        server_msg = send_to_aprs_is(packet)
        match_create = re.search(r":;(.{9})\*", packet)
        match_delete = re.search(r":;(.{9})_", packet)
        if match_create:
            ACTIVE_ALERTS[match_create.group(1)] = packet
        elif match_delete:
            ACTIVE_ALERTS.pop(match_delete.group(1), None)
        return {"ok": True, "transmitted": packet, "server_response": server_msg}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/api/wx/force")
def force_weather_now(x_app_pin: str = Header(default="")):
    if x_app_pin != APP_PIN:
        raise HTTPException(status_code=401, detail="PIN incorrecto")
    fetch_and_transmit_weather()
    return {"ok": True, "message": "Reportes meteorológicos enviados a APRS-IS", "status": LAST_WX_RUN}

@app.get("/api/wx/status")
def get_wx_status(x_app_pin: str = Header(default="")):
    if x_app_pin != APP_PIN:
        raise HTTPException(status_code=401, detail="PIN incorrecto")
    job = scheduler.get_job("wx_job")
    return {
        "auto_enabled": job is not None and job.next_run_time is not None,
        "last_wx_run": LAST_WX_RUN,
        "active_alerts": len(ACTIVE_ALERTS),
        "active_alerts_count": len(ACTIVE_ALERTS),
    }

@app.post("/api/wx/toggle")
def toggle_wx_auto(x_app_pin: str = Header(default="")):
    if x_app_pin != APP_PIN:
        raise HTTPException(status_code=401, detail="PIN incorrecto")
    job = scheduler.get_job("wx_job")
    if job is None:
        raise HTTPException(status_code=404, detail="Tarea WX no encontrada")
    if job.next_run_time is not None:
        job.pause()
        enabled = False
    else:
        job.resume()
        enabled = True
    return {"ok": True, "auto_enabled": enabled}
