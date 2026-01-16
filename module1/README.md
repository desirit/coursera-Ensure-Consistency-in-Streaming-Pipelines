# Module 1: Delivery Guarantees & Architecture

This module introduces the three delivery guarantees in streaming systems and provides a framework for making architectural decisions.

## Learning Objectives

- Understand the three delivery guarantees: Exactly-Once, At-Least-Once, and At-Most-Once
- Learn how to evaluate tradeoffs between consistency, latency, and cost
- Apply a decision framework to real-world pipeline architecture

## Contents

### M1-V3.html - Architecture Visualization

An interactive HTML visualization demonstrating a multi-tier streaming architecture for FreshMart's order processing pipeline.

**Key Concepts Illustrated:**

| Delivery Guarantee | Use Case | Characteristics |
|-------------------|----------|-----------------|
| **Exactly-Once** | Billing, Compliance | Zero loss, zero duplicates |
| **At-Least-Once** | Analytics | Zero loss, duplicates acceptable |
| **At-Most-Once** | Monitoring | Some loss OK, lowest latency |

**To View:**
```bash
# Open in browser
open M1-V3.html
# Or on Linux
xdg-open M1-V3.html
```

### Requirements_Matrix_Template.xlsx

A template for gathering and documenting requirements when designing streaming pipelines. Use this to systematically evaluate delivery guarantee needs for different data flows.

## Decision Framework

When choosing a delivery guarantee, consider:

1. **Cost of Data Loss** - What's the business impact of missing events?
2. **Cost of Duplicates** - Can downstream systems handle or filter duplicates?
3. **Latency Requirements** - How quickly must data be processed?
4. **Implementation Cost** - What infrastructure investment is required?

## Architecture Example

The FreshMart pipeline demonstrates how different paths in the same system can use different guarantees:

```
Sources (Web, Mobile, API)
           │
           ▼
    ┌─────────────┐
    │   Kafka     │
    └─────────────┘
           │
           ▼
    ┌─────────────┐
    │   Flink     │
    └─────────────┘
           │
     ┌─────┼─────┬─────────┐
     │     │     │         │
     ▼     ▼     ▼         ▼
  Billing  Compliance  Analytics  Monitoring
  (E-O)    (E-O)       (ALO)      (AMO)
```

**Legend:** E-O = Exactly-Once, ALO = At-Least-Once, AMO = At-Most-Once
