import os
import socket
import time
from datetime import datetime, timezone
from contextlib import asynccontextmanager
import httpx
from fastapi import FastAPI, Header, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from apscheduler.schedulers.background import BackgroundScheduler

# --- CONFIGURACIÓN PRINCIPAL (XE1RDB) ---
APRS_SERVER = "rotate.aprs2.net"
APRS_PORT = 14580
LOGIN_CALLSIGN = os.getenv("LOGIN_CALLSIGN", "XE1RDB")
SOURCE_CALLSIGN = os.getenv("SOURCE_CALLSIGN", "XE1RDB-2")
APRS_PASSCODE = os.getenv("APRS_PASSCODE", "24247")
APP_PIN = os.getenv("APP_PIN", "2027")

# Estaciones Meteorológicas Automáticas (Morelos)
WX_STATIONS = [
    {"name": "WX-CUERNA", "lat": 18.9242, "lon": -99.2216, "city": "Cuernavaca"},
    {"name": "WX-3MARIA", "lat": 19.0550, "lon": -99.2420, "city": "Tres Marias"},
    {"name": "WX-XOCHI",  "lat": 18.7811, "lon": -99.2308, "city": "Xochitepec"},
]

# --- FUNCIONES DE PROTOCOLO APRS ---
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
    """Abre conexión TCP, autentica y transmite una trama APRS."""
    login_str = f"user {LOGIN_CALLSIGN} pass {APRS_PASSCODE} vers MorelosAPRS-Bridge 1.0\r\n"
    full_packet = f"{packet.strip()}\r\n"
    
    with socket.create_connection((APRS_SERVER, APRS_PORT), timeout=10) as sock:
        banner = sock.recv(1024).decode("utf-8", errors="ignore")
        sock.sendall(login_str.encode("ascii"))
        time.sleep(0.5)
        auth_resp = sock.recv(1024).decode("utf-8", errors="ignore")
        if "unverified" in auth_resp.lower():
            raise RuntimeError(f"Error de autenticación APRS-IS: {auth_resp.strip()}")
        sock.sendall(full_packet.encode("ascii", errors="ignore"))
        time.sleep(0.5)
    return auth_resp.strip()

def fetch_and_transmit_weather():
    """Consulta Open-Meteo y transmite los 3 boletines WX como Objetos APRS."""
    print(f"[{datetime.now()}] Iniciando ciclo meteorológico automático...")
    timestamp = datetime.now(timezone.utc).strftime("%d%H%Mz")
    
    for st in WX_STATIONS:
        try:
            url = (
                f"https://open-meteo.com?"
                f"latitude={st['lat']}&longitude={st['lon']}"
                f"&current=temperature_2m,relative_humidity_2m,precipitation,"
                f"surface_pressure,wind_speed_10m,wind_direction_10m,wind_gusts_10m"
            )
            resp = httpx.get(url, timeout=10)
            data = resp.json().get("current", {})
            
            # Conversiones de Métrico a Imperial APRS
            temp_f = int(round((data.get("temperature_2m", 20.0) * 9 / 5) + 32))
            wind_dir = int(round(data.get("wind_direction_10m", 0))) % 360
            wind_mph = int(round(data.get("wind_speed_10m", 0) * 0.621371))
            gust_mph = int(round(data.get("wind_gusts_10m", 0) * 0.621371))
            rain_1h = int(round(data.get("precipitation", 0) * 3.93701)) # mm a 1/100 pulgada
            humidity = int(round(data.get("relative_humidity_2m", 50)))
            hum_str = "00" if humidity >= 100 else f"{humidity:02d}"
            pressure = int(round(data.get("surface_pressure", 1013.0) * 10)) # hPa a décimas
            
            obj_name = f"{st['name']:<9}"[:9]
            coords = format_aprs_coords(st["lat"], st["lon"])
            
            wx_payload = (
                f"c{wind_dir:03d}s{wind_mph:03d}g{gust_mph:03d}"
                f"t{temp_f:03d}r{rain_1h:03d}p000P000h{hum_str}b{pressure:05d}"
            )
            
            packet = f"{SOURCE_CALLSIGN}>APRS,TCPIP*:;{obj_name}*{timestamp}{coords}_{wx_payload} WX {st['city']}"
            send_to_aprs_is(packet)
            print(f"Transmitido OK: {packet}")
            time.sleep(3) # Espaciado anti-flood
        except Exception as e:
            print(f"Error transmitiendo clima de {st['city']}: {e}")

# --- PLANIFICADOR CADA 15 MINUTOS ---
scheduler = BackgroundScheduler()
scheduler.add_job(fetch_and_transmit_weather, "interval", minutes=15, id="wx_job")

@asynccontextmanager
async def lifespan(app: FastAPI):
    scheduler.start()
    yield
    scheduler.shutdown()

app = FastAPI(title="Puente APRS-IS XE1RDB-2", lifespan=lifespan)

# Permitir conexiones desde Lovable y cualquier navegador
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

class PacketRequest(BaseModel):
    packet: str

# --- ENDPOINTS DE LA API ---
@app.get("/ping")
def health_check():
    """Ruta pública para UptimeRobot (mantiene despierto el servidor)."""
    return {"status": "ok", "callsign": SOURCE_CALLSIGN}

@app.post("/api/transmit")
def transmit_alert(req: PacketRequest, x_app_pin: str = Header(default="")):
    """Recibe una trama desde Lovable y la envía a APRS-IS."""
    if x_app_pin != APP_PIN:
        raise HTTPException(status_code=401, detail="PIN incorrecto")
    
    packet = req.packet.strip()
    # Asegurar que la trama salga con el indicativo autorizado
    if not packet.startswith(f"{SOURCE_CALLSIGN}>"):
        if ">" in packet:
            _, body = packet.split(">", 1)
            packet = f"{SOURCE_CALLSIGN}>{body}"
        else:
            packet = f"{SOURCE_CALLSIGN}>APRS,TCPIP*:{packet}"
            
    try:
        server_msg = send_to_aprs_is(packet)
        return {"ok": True, "transmitted": packet, "server_response": server_msg}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/api/wx/force")
def force_weather_now(x_app_pin: str = Header(default="")):
    """Permite forzar el envío del clima manualmente."""
    if x_app_pin != APP_PIN:
        raise HTTPException(status_code=401, detail="PIN incorrecto")
    fetch_and_transmit_weather()
    return {"ok": True, "message": "Reportes meteorológicos enviados a APRS-IS"}
@app.get("/api/wx/status")
def get_wx_status(x_app_pin: str = Header(default="")):
    if x_app_pin != APP_PIN:
        raise HTTPException(status_code=401, detail="PIN incorrecto")
    job = scheduler.get_job("wx_job")
    return {"auto_enabled": job is not None and job.next_run_time is not None}

@app.post("/api/wx/toggle")
def toggle_wx_auto(x_app_pin: str = Header(default="")):
    if x_app_pin != APP_PIN:
        raise HTTPException(status_code=401, detail="PIN incorrecto")
    job = scheduler.get_job("wx_job")
    if job and job.next_run_time is not None:
        scheduler.pause_job("wx_job")
        return {"auto_enabled": False}
    else:
        scheduler.resume_job("wx_job")
        return {"auto_enabled": True}
