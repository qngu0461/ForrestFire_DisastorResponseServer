import asyncio
import websockets
import json
import datetime
import ssl

# Maximum number of connections to prevent overload
MAX_CONNECTIONS = 100

# Store connected clients and their roles
connected_clients = {} #{websocket: role}
online_users = set()

async def handle_client(websocket):
    # Check connection limit
    if len(connected_clients) >= MAX_CONNECTIONS:
        await websocket.send(json.dumps({"error": "Server is at capacity"}))
        await websocket.close()
        return
    
    try:
        async for message in websocket:
            # Parse and validate incoming message
            try:
                data = json.loads(message)

                # Handle user connection
                if data["type"] == "user_connect":
                    role = data["role"]
                    connected_clients[websocket] = role
                    online_users.add(role)
                    # Broadcast updated user list to all clients
                    await broadcast_user_list()
                # Handle resource update
                elif data["type"] == "resource_update":
                    required_fields = ["resource", "location", "role"]
                    if not all(field in data for field in required_fields):
                        await websocket.send(json.dumps({"error": "Missing required fields"}))
                        continue
                    # Create broadcast message for resource update
                    response = {
                        "type": "resource_update",
                        "message": f"{data['role']} allocated: {data['resource']} at {data['location']}",
                        "timestamp": datetime.datetime.now().strftime("%Y-%m-d %H:%M:%S"),
                        "sender": data["role"]
                    }
                    # Broadcast to all clients
                    await broadcast(response)
                #Handle chat message
                elif data["type"] == "chat_message":
                    required_fields = ["message", "sender", "recipient", "timestamp"]
                    if not all(field in data for field in required_fields):
                        await websocket.send(json.dumps({"error": "Missing required fields"}))
                        continue

                    response = {
                        "type": "chat_message",
                        "message": data["message"],
                        "timestamp": data["timestamp"],
                        "sender": data["sender"],
                        "recipient": data["recipient"]
                    }
                    # Send to sender and recipient
                    sender = data["sender"]
                    recipient = data["recipient"]
                    for client, role in connected_clients.items():
                        if role == sender or role == recipient:
                            try:
                                await client.send(json.dumps(response))
                            except websockets.exceptions.ConnectionClosed:
                                pass

                else:
                    await websocket.send(json.dumps({"error": "Invalid message type"}))
                    continue

                print(f"Received: {data}")

            except json.JSONDecodeError:
                await websocket.send(json.dumps({"error": "Invalid JSON format"}))

    except Exception as e:
        print(f"Error: {e}")

    finally:
        # Remove disconnected client
        if websocket in connected_clients:
            role = connected_clients[websocket]
            online_users.discard(role)
            del connected_clients[websocket]
            await broadcast_user_list()

# Broadcast a message to all clients
async def broadcast(message):
    disconnected_clients = []
    for client in list(connected_clients.keys()):
        try:
            await client.send(json.dumps(message))
        except websockets.exceptions.ConnectionClosed:
            disconnected_clients.append(client)

    # Clean disconnected client
    for client in disconnected_clients:
        if client in connected_clients:
            role = connected_clients[client]
            online_users.discard(role)
            del connected_clients[client]

# Broadcast updated user list to all clients
async def broadcast_user_list():
    user_list = list(online_users)
    response = {
        "type": "user_list",
        "users": user_list
    }

    disconnected_clients = []
    for client in list(connected_clients.keys()):
        try:
            await client.send(json.dumps(response))
        except:
            disconnected_clients.append(client)
    
    # Clean disconnected client
    for client in disconnected_clients:
        if client in connected_clients:
            role = connected_clients[client]
            online_users.discard(role)
            del connected_clients[client]

# Configure SSL for wss:// (commented for demo; requires cert.pem and key.pem)
# ssl_context = ssl.SSLContext(ssl.PRTOCOL_TLS_SERVER)
# ssl_context.load_cert_chain(certfile="cert.pem", keyfile-"key.pem")
# start_server = websockets.serve(handle_client, "localhost", 8765, ssl=ssl_context)

# Run the server
async def main():
    server = await websockets.serve(handle_client, "localhost", 8765)
    print("Disaster Response WebSocket Server running on ws://localhost:8765")
    await server.wait_closed()

if __name__ == "__main__":
    asyncio.run(main())