import asyncio
import json
import os
import secrets
import uuid
from collections import defaultdict
from pathlib import Path

from dotenv import load_dotenv
from websockets.asyncio.server import broadcast, serve


load_dotenv(Path(__file__).with_name(".env"))

clientes_por_protocolo = defaultdict(set)
APPID_VALIDO = os.getenv("APPID", "").strip()
EVENTOS_ORDEN = ("tomar_foto", "tomar_video", "parar_video")

if not APPID_VALIDO:
    raise RuntimeError("Falta APPID en el archivo .env")


async def manejar_cliente(websocket):
    suscripciones = set()

    try:
        async for contenido in websocket:
            try:
                mensaje = json.loads(contenido)
            except json.JSONDecodeError:
                await websocket.send(json.dumps({
                    "evento": "error",
                    "mensaje": "JSON inválido"
                }))
                continue

            evento = mensaje.get("evento")
            id_protocolo = str(mensaje.get("id_protocolo", "")).strip()

            if evento == "suscribir_protocolo":
                if not id_protocolo:
                    continue

                clientes_por_protocolo[id_protocolo].add(websocket)
                suscripciones.add(id_protocolo)

                print(f"Navegador conectado al protocolo {id_protocolo}")

                await websocket.send(json.dumps({
                    "evento": "suscripcion_correcta",
                    "id_protocolo": int(id_protocolo)
                }))

            elif evento in EVENTOS_ORDEN:
                appid_recibido = websocket.request.headers.get("appid", "")

                if not secrets.compare_digest(appid_recibido, APPID_VALIDO):
                    await websocket.send(json.dumps({
                        "respuesta": "CREDENCIALES INVALIDAS",
                        "status": "error"
                    }))
                    continue

                if not id_protocolo:
                    await websocket.send(json.dumps({
                        "evento": "error",
                        "mensaje": "Falta id_protocolo"
                    }))
                    continue

                mensaje["command_id"] = mensaje.get(
                    "command_id",
                    str(uuid.uuid4())
                )

                destinos = clientes_por_protocolo.get(id_protocolo, set())

                broadcast(destinos, json.dumps(mensaje))

                print(
                    f"Orden {evento} enviada al protocolo "
                    f"{id_protocolo}. Clientes: {len(destinos)}"
                )

                await websocket.send(json.dumps({
                    "evento": "orden_aceptada",
                    "orden": evento,
                    "id_protocolo": int(id_protocolo),
                    "clientes_notificados": len(destinos),
                    "command_id": mensaje["command_id"]
                }))

    finally:
        for id_protocolo in suscripciones:
            clientes_por_protocolo[id_protocolo].discard(websocket)

            if not clientes_por_protocolo[id_protocolo]:
                del clientes_por_protocolo[id_protocolo]


async def main():
    async with serve(manejar_cliente, "0.0.0.0", 3001):
        print("WebSocket activo en ws://localhost:3001")
        await asyncio.get_running_loop().create_future()


if __name__ == "__main__":
    asyncio.run(main())
