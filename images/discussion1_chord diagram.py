"""
Animated Times-Table Rose (Modular Multiplication on a Circle)
- Unique, mesmerizing classroom demo for modular arithmetic & symmetry.
- Also works as a calm visual for paced-breathing breaks.

How it works:
  N points around a unit circle represent 0..N-1.
  For each i, draw a chord from point i to (m * i) mod N.
  We animate m as a smoothly increasing real number so the pattern morphs.
"""

import numpy as np
import matplotlib.pyplot as plt
from matplotlib.collections import LineCollection
from matplotlib.animation import FuncAnimation

# ----------------------------
# Parameters you can tweak
# ----------------------------
N = 200        # number of points around the circle (try 150–400)
m_start = 2.0  # starting multiplier
m_speed = 0.02 # change in multiplier per frame (smaller = slower morph)
frames = 800   # total animation frames
interval = 30  # milliseconds between frames

# ----------------------------
# Prepare circle points
# ----------------------------
theta = np.linspace(0, 2*np.pi, N, endpoint=False)
points = np.stack((np.cos(theta), np.sin(theta)), axis=1)  # shape (N, 2)

# ----------------------------
# Helper to build line segments
# ----------------------------
def segments_for(multiplier: float) -> np.ndarray:
    """
    Build Nx2x2 array of line segments from each point i
    to the point at angle 2π * ((multiplier * i) mod N) / N.
    Allowing 'multiplier' to be non-integer creates smooth morphing.
    """
    idx = np.arange(N, dtype=float)
    dest_idx = (idx * multiplier) % N
    dest_angles = 2 * np.pi * dest_idx / N
    dest = np.stack((np.cos(dest_angles), np.sin(dest_angles)), axis=1)
    segs = np.stack((points, dest), axis=1)  # (N, 2, 2)
    return segs

# ----------------------------
# Figure setup
# ----------------------------
fig, ax = plt.subplots(figsize=(6, 6))
ax.set_aspect('equal', 'box')
ax.axis('off')

# Optional: faint unit circle guide (no color set; uses default style)
circle = plt.Circle((0, 0), 1.0, fill=False, linewidth=1.0, alpha=0.6)
ax.add_artist(circle)

# Initial line collection
segs0 = segments_for(m_start)
lc = LineCollection(segs0, linewidths=0.6, alpha=0.9)  # default color cycle
ax.add_collection(lc)

# Live label
label = ax.text(0, -1.10, "", ha="center", va="top", fontsize=10)

# ----------------------------
# Animation update
# ----------------------------
def update(frame):
    m = m_start + m_speed * frame
    lc.set_segments(segments_for(m))
    label.set_text(f"Times-Table Rose • N = {N} • m = {m:.2f}")
    return lc, label

ani = FuncAnimation(fig, update, frames=frames, interval=interval, blit=True)

# Show the live animation window
plt.show()

# To save (optional):
# ani.save("times_table_rose.mp4", fps=1000//interval, dpi=150)
# or as gif (requires imagemagick or pillow writers configured):
# ani.save("times_table_rose.gif", fps=1000//interval, dpi=150)
