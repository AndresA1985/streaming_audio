import asyncio
import json
import uuid
from collections import defaultdict

from websockets.asyncio.server import broadcast, serve


# Navegadores conectados, agrupados por protocolo.
clientes_por_protocolo = defaultdict(set)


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

            # Este mensaje lo envía automáticamente index.blade.php.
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

            # Esta orden puede venir desde Postman o desde HoloLens.
            elif evento == "tomar_foto":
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

                # Envía la orden al navegador del protocolo.
                broadcast(destinos, json.dumps(mensaje))

                print(
                    f"Orden tomar_foto enviada al protocolo "
                    f"{id_protocolo}. Clientes: {len(destinos)}"
                )

                # Respuesta para Postman o HoloLens.
                await websocket.send(json.dumps({
                    "evento": "orden_aceptada",
                    "id_protocolo": int(id_protocolo),
                    "clientes_notificados": len(destinos),
                    "command_id": mensaje["command_id"]
                }))

    finally:
        # Elimina conexiones cerradas.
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