import asyncio
import websockets
import time
import os

HOST = "0.0.0.0"
PORT = 8765
TOTAL_IMAGES = 100
SAVE_DIR = r"./received_images" # Folder where images will be saved

# Create directory if it doesn't exist
os.makedirs(SAVE_DIR, exist_ok=True)

async def handler(websocket):
    print(f"Client connected from {websocket.remote_address}")
    start_time = None
    received_count = 0

    try:
        while received_count < TOTAL_IMAGES:
            # Receive combined packet (header + image bytes)
            payload = await websocket.recv()
            
            if received_count == 0:
                start_time = time.perf_counter()
            
            # Extract the 4-byte header to find the image number
            img_index = int.from_bytes(payload[:4], byteorder='big')
            image_bytes = payload[4:]
            
            received_count += 1
            
            # Save the actual image to disk
            save_path = os.path.join(SAVE_DIR, f"img_{img_index}.jpg")
            with open(save_path, "wb") as f:
                f.write(image_bytes)

            # Reply with an ACK containing the image index
            await websocket.send(f"ACK-{img_index}")

        end_time = time.perf_counter()
        elapsed = end_time - start_time
        print(f"\n[SUCCESS] Received and saved all {TOTAL_IMAGES} images!")
        print(f"Total Transfer Time: {elapsed:.4f} seconds")
        print(f"Average Speed: {TOTAL_IMAGES / elapsed:.2f} images/sec")

    except websockets.ConnectionClosed:
        print("Connection closed prematurely.")

async def main():
    print(f"Server starting on ws://{HOST}:{PORT}...")
    async with websockets.serve(handler, HOST, PORT, max_size=None):
        await asyncio.Future()

if __name__ == "__main__":
    asyncio.run(main())