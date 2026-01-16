#!/usr/bin/env python3
"""
GPS Event Data Generator for Module 3 Video 3
Evaluating Watermarks Through Arrival Pattern Analysis

This script generates a realistic dataset of GPS telemetry events
with arrival delays that match the locked script values:
- P85 ≈ 5 seconds (15% drop rate with 5s watermark)
- P90 ≈ 8 seconds (10% drop rate with 8s watermark)
- P95 ≈ 10 seconds
- P99 ≈ 25 seconds (outliers from poor cellular coverage)

Scenario: FleetTrack logistics company with 25,000 delivery trucks
- GPS coordinates sent every 30 seconds
- Mobile network latency causes out-of-order arrival
- Some trucks in areas with poor cellular coverage

Run: python generate_gps_events.py
Output: gps_events.csv (10,000 events)
"""

import csv
import random
import numpy as np
from datetime import datetime, timezone, timedelta

# ============================================================
# CONFIGURATION - Tuned to match locked script values
# ============================================================
NUM_EVENTS = 10000
NUM_TRUCKS = 500
OUTPUT_FILE = 'gps_events.csv'

# Seed for reproducibility
random.seed(42)
np.random.seed(42)

# Delay distribution parameters (in seconds)
# We use a mixture model:
# - 70% of events: low delay (good cellular) - exponential with mean 2s
# - 25% of events: moderate delay (typical mobile) - exponential with mean 6s  
# - 5% of events: high delay (poor coverage) - exponential with mean 20s

def generate_delay():
    """
    Generate a realistic network delay using mixture distribution.
    
    Target percentiles (to match locked script values):
    - P50 ≈ 1.2s
    - P75 ≈ 3.0s
    - P85 ≈ 5.0s  (5s watermark captures 85%, drops 15%)
    - P90 ≈ 8.0s  (8s watermark captures 90%, drops 10%)
    - P95 ≈ 10.0s
    - P99 ≈ 25.0s
    """
    r = random.random()
    
    if r < 0.80:
        # Good cellular coverage - low delay (majority of fleet)
        delay = np.random.exponential(scale=1.2)
    elif r < 0.92:
        # Moderate cellular - typical mobile network delay
        delay = 3.5 + np.random.exponential(scale=2.5)
    else:
        # Poor coverage areas - high delay (rural routes, tunnels)
        delay = 8.0 + np.random.exponential(scale=10.0)
    
    # Ensure minimum delay of 0.1s (network propagation)
    return max(0.1, delay)


def generate_events():
    """Generate GPS telemetry events with realistic delays."""
    
    events = []
    base_time = datetime(2025, 1, 15, 8, 0, 0, tzinfo=timezone.utc)
    
    print(f"Generating {NUM_EVENTS} GPS events from {NUM_TRUCKS} trucks...")
    
    for i in range(NUM_EVENTS):
        # Assign to a truck
        truck_id = f"TRUCK-{random.randint(1, NUM_TRUCKS):04d}"
        
        # Event timestamp (when GPS reading was taken)
        # Events spread over 2 hours with some randomness
        event_offset = (i / NUM_EVENTS) * 7200 + random.uniform(-30, 30)
        event_time = base_time + timedelta(seconds=event_offset)
        
        # Generate network delay
        delay_seconds = generate_delay()
        
        # Processing timestamp (when event arrived at Kafka)
        processing_time = event_time + timedelta(seconds=delay_seconds)
        
        # GPS coordinates (random within continental US bounds)
        latitude = random.uniform(25.0, 48.0)
        longitude = random.uniform(-125.0, -70.0)
        
        # Speed (mph)
        speed = random.uniform(0, 75)
        
        # Battery level
        battery = random.uniform(20, 100)
        
        events.append({
            'event_id': f'EVT-{i+1:06d}',
            'truck_id': truck_id,
            'event_timestamp': event_time.isoformat(),
            'processing_timestamp': processing_time.isoformat(),
            'delay_seconds': round(delay_seconds, 3),
            'latitude': round(latitude, 6),
            'longitude': round(longitude, 6),
            'speed_mph': round(speed, 1),
            'battery_percent': round(battery, 1)
        })
    
    return events


def calculate_statistics(events):
    """Calculate and display delay statistics."""
    
    delays = [e['delay_seconds'] for e in events]
    
    print("\n" + "=" * 60)
    print("  DELAY DISTRIBUTION STATISTICS")
    print("=" * 60)
    
    stats = {
        'min': np.min(delays),
        'max': np.max(delays),
        'mean': np.mean(delays),
        'std': np.std(delays),
        'p50': np.percentile(delays, 50),
        'p75': np.percentile(delays, 75),
        'p85': np.percentile(delays, 85),
        'p90': np.percentile(delays, 90),
        'p95': np.percentile(delays, 95),
        'p99': np.percentile(delays, 99),
    }
    
    print(f"\n  Basic Statistics:")
    print(f"    Min:    {stats['min']:.2f}s")
    print(f"    Max:    {stats['max']:.2f}s")
    print(f"    Mean:   {stats['mean']:.2f}s")
    print(f"    StdDev: {stats['std']:.2f}s")
    
    print(f"\n  Percentiles:")
    print(f"    P50:  {stats['p50']:.2f}s")
    print(f"    P75:  {stats['p75']:.2f}s")
    print(f"    P85:  {stats['p85']:.2f}s  ← 5s watermark captures ~85%")
    print(f"    P90:  {stats['p90']:.2f}s  ← 8s watermark captures ~90%")
    print(f"    P95:  {stats['p95']:.2f}s")
    print(f"    P99:  {stats['p99']:.2f}s")
    
    # Watermark capture rates
    print(f"\n  Watermark Capture Analysis:")
    for wm in [5, 8, 10, 15]:
        captured = sum(1 for d in delays if d <= wm)
        pct = (captured / len(delays)) * 100
        dropped = 100 - pct
        print(f"    {wm}s watermark: captures {pct:.1f}%, drops {dropped:.1f}%")
    
    print("=" * 60)
    
    return stats


def save_to_csv(events, filename):
    """Save events to CSV file."""
    
    fieldnames = [
        'event_id', 'truck_id', 'event_timestamp', 'processing_timestamp',
        'delay_seconds', 'latitude', 'longitude', 'speed_mph', 'battery_percent'
    ]
    
    with open(filename, 'w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(events)
    
    print(f"\n✅ Saved {len(events)} events to {filename}")


def main():
    print("\n" + "=" * 60)
    print("  GPS EVENT DATA GENERATOR")
    print("  Module 3 Video 3 - Watermark Evaluation Demo")
    print("=" * 60)
    
    # Generate events
    events = generate_events()
    
    # Calculate and display statistics
    stats = calculate_statistics(events)
    
    # Save to CSV
    save_to_csv(events, OUTPUT_FILE)
    
    print(f"\n📊 Data ready for Jupyter notebook analysis!")
    print(f"   Load with: df = pd.read_csv('{OUTPUT_FILE}')")
    print()


if __name__ == '__main__':
    main()
