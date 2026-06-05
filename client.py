import asyncio
import websockets
import time
import os
import matplotlib.pyplot as plt

# Configuration
SERVER_IP = "192.168.1.202"
PORT = 8765
TOTAL_IMAGES = 100
IMAGE_FOLDER_PATH = r"C:\Users\lmi\Desktop\websockets\sending_images"

# Automated sweep sizes (1 to 100 in multiples of 10)
PIPELINE_SIZES = list(range(1,101))

async def ack_receiver(websocket, total_images, finished_event):
    """Listens for acknowledgments to track completion."""
    received_acks = 0
    try:
        while received_acks < total_images:
            await websocket.recv()
            received_acks += 1
    except websockets.ConnectionClosed:
        pass
    finally:
        finished_event.set()

async def send_image_worker(websocket, image_bytes, image_index, semaphore):
    """Pushes pre-loaded image bytes into the pipeline."""
    async with semaphore:
        header = image_index.to_bytes(4, byteorder='big')
        await websocket.send(header + image_bytes)

async def run_benchmark(pipeline_size, loaded_images):
    """Handles connection and metrics collection for a specific pipeline depth."""
    uri = f"ws://{SERVER_IP}:{PORT}"
    total_images = len(loaded_images)
    
    async with websockets.connect(uri, max_size=None) as websocket:
        semaphore = asyncio.Semaphore(pipeline_size)
        finished_event = asyncio.Event()
        
        # Start background receiver
        asyncio.create_task(ack_receiver(websocket, total_images, finished_event))
        
        start_time = time.perf_counter()
        
        # Schedule all concurrent workers
        send_tasks = []
        for index, image_bytes in enumerate(loaded_images, start=1):
            task = asyncio.create_task(send_image_worker(websocket, image_bytes, index, semaphore))
            send_tasks.append(task)
            
        await asyncio.gather(*send_tasks)
        await finished_event.wait()
        
        end_time = time.perf_counter()
        total_time = end_time - start_time
        throughput = total_images / total_time
        return total_time, throughput

async def main():
    # Gather and filter files
    valid_extensions = ('.jpg', '.jpeg', '.png', '.bmp', '.webp')
    all_files = [os.path.join(IMAGE_FOLDER_PATH, f) for f in os.listdir(IMAGE_FOLDER_PATH) if f.lower().endswith(valid_extensions)]
    all_files = all_files[:TOTAL_IMAGES]
    
    if len(all_files) < TOTAL_IMAGES:
        print(f"[Warning] Only found {len(all_files)} images. Benchmarking with available files.")
    if not all_files:
        print("[Error] No valid images found in path directory.")
        return
        
    print("Step 1: Pre-loading images into RAM to eliminate Disk I/O bottlenecks...")
    loaded_images = []
    for file_path in all_files:
        with open(file_path, "rb") as f:
            loaded_images.append(f.read())
            
    times = []
    throughputs = []
    
    print("\nStep 2: Starting automated execution sweep...")
    for size in PIPELINE_SIZES:
        print(f" -> Testing Pipeline Size = {size}...", end="", flush=True)
        try:
            total_time, throughput = await run_benchmark(size, loaded_images)
            times.append(total_time)
            throughputs.append(throughput)
            print(f" Done! Time: {total_time:.3f}s | Throughput: {throughput:.1f} img/s")
            
            # Brief cooldown sleep so the remote OS can smoothly clear network sockets
            await asyncio.sleep(1.0)
        except Exception as e:
            print(f" Failed! Error: {e}")
            break
            
    print("\nStep 3: Compiling benchmarks and generating performance curves...")
    
    # Generate the dual-axis graph without calling restricted .figure()
    fig, ax1 = plt.subplots(figsize=(10, 6))

    # Primary axis - Pipeline execution duration
    color_time = 'tab:red'
    ax1.set_xlabel('Pipeline Size (Concurrency Depth)', fontweight='bold', labelpad=10)
    ax1.set_ylabel('Total Transfer Time (seconds)', color=color_time, fontweight='bold')
    ax1.plot(PIPELINE_SIZES[:len(times)], times, marker='o', color=color_time, linewidth=2.5, label='Time (s)')
    ax1.tick_params(axis='y', labelcolor=color_time)
    ax1.grid(True, linestyle='--', alpha=0.5)

    # Secondary axis - Network Throughput
    ax2 = ax1.twinx()  
    color_thru = 'tab:blue'
    ax2.set_ylabel('Network Throughput (images/sec)', color=color_thru, fontweight='bold')
    ax2.plot(PIPELINE_SIZES[:len(throughputs)], throughputs, marker='s', color=color_thru, linewidth=2.5, label='Throughput')
    ax2.tick_params(axis='y', labelcolor=color_thru)

    plt.title('Websocket Concurrency Profiling\nLocating the Inflection Point of Diminishing Returns', fontsize=13, pad=15, fontweight='bold')
    fig.tight_layout()
    
    output_filename = 'pipeline_inflection_point.png'
    plt.savefig(output_filename, dpi=300, bbox_inches='tight')
    print(f"[SUCCESS] Analysis graph saved locally to: '{output_filename}'")

if __name__ == "__main__":
    asyncio.run(main())