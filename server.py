# Proyecto Semestral TicTacToe 3D Multiplayer - Servidor de reenvío (Render)
# Jonathan Quintero 8-1015-1974 1SF133
import asyncio
import websockets
import json
import os

PORT = int(os.environ.get("PORT", 8765))

clientes = {}          # id_jugador -> websocket
siguiente_id = 0
lock = asyncio.Lock()


async def manejar_cliente(websocket):
    global siguiente_id

    async with lock:
        if len(clientes) >= 2:
            await websocket.close(reason="Sala llena")
            return
        mi_id = siguiente_id
        siguiente_id += 1
        clientes[mi_id] = websocket

    try:
        await websocket.send(json.dumps({"tipo": "asignar_id", "id": mi_id}))

        if len(clientes) == 2:
            for ws in clientes.values():
                await ws.send(json.dumps({"tipo": "iniciar"}))

        async for mensaje in websocket:
            datos = json.loads(mensaje)
            # Reenviar el mensaje (movimiento o reiniciar) al otro jugador
            for otro_id, ws in clientes.items():
                if otro_id != mi_id:
                    await ws.send(json.dumps(datos))

    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        async with lock:
            clientes.pop(mi_id, None)
            for ws in clientes.values():
                try:
                    await ws.send(json.dumps({"tipo": "desconexion"}))
                except Exception:
                    pass
            # Reiniciamos la sala para que otros dos jugadores puedan entrar
            clientes.clear()
            siguiente_id = 0


async def main():
    async with websockets.serve(manejar_cliente, "0.0.0.0", PORT, ping_interval=20, ping_timeout=20):
        print(f"Servidor escuchando en el puerto {PORT}")
        await asyncio.Future()  # correr para siempre


if __name__ == "__main__":
    asyncio.run(main())
