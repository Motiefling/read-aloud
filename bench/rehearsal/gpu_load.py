"""A plain CUDA load for the gaming-mode test: holds ``--gb`` of VRAM and keeps the GPU busy
with matmuls until ``--seconds`` pass or the stop file appears. Not one of Port's apps."""

import argparse
import time
from pathlib import Path

import torch

ap = argparse.ArgumentParser()
ap.add_argument("--gb", type=float, default=7.0)
ap.add_argument("--seconds", type=float, default=600)
ap.add_argument("--stop-file", type=Path)
a = ap.parse_args()
hold = torch.empty(int(a.gb * 1024**3), dtype=torch.uint8, device="cuda")
x = torch.randn(4096, 4096, device="cuda")
print(f"holding {a.gb} GB", flush=True)
t0 = time.time()
while time.time() - t0 < a.seconds and not (a.stop_file and a.stop_file.exists()):
    for _ in range(20):
        x = torch.tanh(x @ x)
    torch.cuda.synchronize()
    time.sleep(0.05)
print("load done", flush=True)
