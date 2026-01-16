# Module 3: Watermark Evaluation

This module demonstrates how to analyze event arrival patterns to select optimal watermark configurations for streaming pipelines.

## Learning Objectives

- Understand how watermarks handle late-arriving events
- Analyze arrival delay distributions using percentiles
- Make data-driven watermark configuration decisions
- Balance tradeoffs between latency and data completeness

## Contents

| File | Description |
|------|-------------|
| `M3V3_Watermark_Evaluation.ipynb` | Interactive Jupyter notebook with analysis |
| `generate_gps_events.py` | Synthetic data generator |
| `gps_events.csv` | Pre-generated sample dataset (10,000 events) |

## Scenario: FleetTrack GPS Telemetry

A logistics company with 500 delivery trucks sending GPS coordinates every 30 seconds. Mobile network latency causes events to arrive out-of-order.

**Business Requirement:** Route deviation alerts must have P95 latency < 10 seconds.

## Quick Start

### Option 1: Run the Jupyter Notebook

```bash
# Install dependencies
pip install pandas numpy matplotlib jupyter

# Launch the notebook
jupyter notebook M3V3_Watermark_Evaluation.ipynb
```

### Option 2: Regenerate the Dataset

```bash
# Generate fresh GPS events with realistic delay distribution
python generate_gps_events.py
```

## Delay Distribution

The generated data simulates realistic mobile network delays:

| Percentile | Delay | Interpretation |
|------------|-------|----------------|
| P50 | ~1.2s | Median - half of events arrive faster |
| P75 | ~3.0s | 75% of events within this time |
| **P85** | **~5.0s** | 5-second watermark captures 85% |
| **P90** | **~8.0s** | 8-second watermark captures 90% |
| P95 | ~10.0s | 5% of events arrive later |
| P99 | ~25.0s | Outliers from poor cellular coverage |

## Watermark Strategy Comparison

### The Latency Formula

For event-time processing, end-to-end latency is:

```
P95_latency = window_size + watermark_delay + processing_time
```

For route deviation alerts (no windowing, 2s processing time):

| Strategy | Watermark | Latency | Drop Rate | Meets SLA? |
|----------|-----------|---------|-----------|------------|
| Strategy A | 5 seconds | 7s | ~15% | Yes |
| Strategy B | 8 seconds | 10s | ~10% | At boundary |

### Recommendation

**Selected: 5-second watermark**

- Latency: 7 seconds (safely under 10s SLA)
- Drop rate: ~15% of events
- Trade-off: Accept late events being dropped to meet latency SLA

**Handling dropped events:**
- Configure `allowedLateness` for side output
- Late events go to secondary processing path
- Still available for historical analytics, just not real-time alerts

## Key Insights

1. **Data-Driven Configuration** - Watermark values should be derived from empirical data, not arbitrary numbers

2. **The Long Tail** - A small percentage of events (poor cellular coverage) causes the long delay tail

3. **SLA Constraints** - Business requirements determine what tradeoffs are acceptable

4. **No Perfect Solution** - Every watermark choice involves tradeoffs between completeness and latency

## Notebook Outline

1. **Load and Preview Data** - Import GPS events and examine structure
2. **Calculate Statistics** - Compute percentile distributions
3. **Visualize Distribution** - Histogram with percentile markers
4. **Evaluate Strategies** - Compare different watermark options
5. **Apply SLA Constraint** - Determine which strategies meet requirements
6. **Final Recommendation** - Document justified decision

## Data Schema

The `gps_events.csv` contains:

| Column | Type | Description |
|--------|------|-------------|
| event_id | string | Unique event identifier |
| truck_id | string | Truck identifier (TRUCK-0001 to TRUCK-0500) |
| event_timestamp | datetime | When GPS reading was taken |
| processing_timestamp | datetime | When event arrived at streaming system |
| delay_seconds | float | Network delay (processing - event time) |
| latitude | float | GPS latitude (US bounds) |
| longitude | float | GPS longitude (US bounds) |
| speed_mph | float | Vehicle speed |
| battery_percent | float | Device battery level |
