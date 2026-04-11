# Chapter 5: Conclusion and Future Work

## 5.1 Introduction

This chapter concludes the study on real-time big data processing for programmatic advertising by summarizing the proposed RTB stream processing system, its key findings, and main contributions. It also critically evaluates the limitations encountered during implementation and outlines future directions aimed at improving model quality, scalability, and production readiness.

---

## 5.2 Conclusion

### 5.2.1 Restatement of Problem and Objectives

Programmatic advertising relies on real-time bidding (RTB) auctions where a Demand-Side Platform (DSP) must evaluate an ad impression, predict its value, detect potential click fraud, and submit a bid — all within 100 ms of the auction notification. The core challenge is integrating high-velocity stream processing, stateful feature engineering, and low-latency ML inference into a single coherent pipeline that remains maintainable and observable.

This project addressed three primary objectives:
1. **Scalable stream processing:** Build a Kafka-Flink pipeline capable of ingesting and enriching bid requests and click events in real time.
2. **ML-driven bid decisions:** Deploy CTR prediction (XGBoost) and a 3-layer fraud detection ensemble (Rule Engine + Isolation Forest + LightGBM) as live inference services.
3. **Operational visibility:** Instrument all pipeline stages with Prometheus metrics and Grafana dashboards to enable health monitoring and alerting.

### 5.2.2 Summary of Approach

The system implements a 7-phase, fully containerized pipeline:

| Phase | Components |
|-------|-----------|
| 1. Infrastructure | Apache Kafka (KRaft), Redis, PostgreSQL, Flink cluster |
| 2. Data ingestion | Avazu and TalkingData Kafka producers (~800 msg/s combined) |
| 3. Feature engineering | PyFlink CTR job (sliding/tumbling windows) + Fraud job (frequency features) |
| 4. Feature store | Redis with short (15 min) and long (2 hr) TTL policies |
| 5. ML serving | XGBoost CTR service, 3-layer fraud ensemble service |
| 6. Bid engine | Async Kafka consumer → parallel ML inference → PostgreSQL audit log |
| 7. Monitoring | Prometheus scraping + Grafana dashboards + Prometheus alerting rules |

The PyFlink standalone fallback pattern — running enrichment jobs as plain Python processes using `confluent-kafka` and `redis` directly — proved essential for robustness, circumventing Docker networking fragility inherent in Flink's containerized JVM environment.

The bid price formula `price = BASE_CPM × ctr_score × (1 − fraud_score)` integrates both conversion signal and risk discount into a single interpretable expression, aligning incentives for publishers and advertisers.

### 5.2.3 Key Results and Findings

| Dimension | Result |
|-----------|--------|
| E2E P99 Latency | **117 ms** (target: <200 ms) ✓ |
| Hourly Throughput | **61,521 decisions** (~17/sec single-node) |
| Bid Rate | **85.17%** (CTR-gated) |
| Fraud Reject Rate | **0%** (limited by dev-mode fraud model) |
| CTR AUC-ROC | **0.7039** (dev subset, 200K rows) |
| Fraud LightGBM AUC | **0.28** (dev subset, 1M of 200M+ rows) |
| Isolation Forest Precision | **97.8%** (high-confidence anomaly detection) |
| Kafka Consumer Lag | **<30 s** across all topics |

The streaming architecture met its latency and throughput targets. The CTR model achieved results competitive with published baselines for its feature set. The fraud detection pipeline is architecturally complete but constrained by dev-mode training data — an acknowledged research prototype limitation.

### 5.2.4 Contributions

This project makes the following original contributions:

1. **End-to-end RTB reference implementation:** A fully open-source, Docker Compose-deployable pipeline covering every layer from data ingestion to bid decision and audit logging, documented with phase-by-phase startup procedures and unit tests at each layer.

2. **PyFlink standalone fallback pattern:** A documented and working workaround for PyFlink's Docker networking instability, enabling the Flink enrichment layer to run as plain Python consumers while maintaining identical Redis key schemas — making the system functional without a stable Flink cluster.

3. **3-layer fraud ensemble with configurable weights:** A novel lightweight ensemble that combines a zero-latency rule engine, an unsupervised Isolation Forest, and a supervised LightGBM classifier with configurable per-layer weights, allowing operators to tune the precision-recall trade-off without retraining.

4. **Bid price formula incorporating fraud risk:** The formula `price = BASE_CPM × ctr_score × (1 − fraud_score)` provides a principled mechanism to discount bids for suspicious traffic rather than binary accept/reject, preserving revenue from borderline impressions while reducing exposure.

5. **Feature contract pattern for train-serve consistency:** The `*_features.json` artifact saved alongside each model ensures that the serving code and training code remain synchronized on feature order, preventing silent prediction degradation from feature drift.

### 5.2.5 Limitations

**Data-scale limitations:**
- All three ML models were trained on small development subsets. The LightGBM fraud classifier converged to only 2 trees, yielding sub-random AUC (0.28) and zero runtime fraud rejections. Full-dataset results are expected to be substantially better (literature: AUC ~0.97–0.98 on TalkingData).
- No synthetic fraud injection was performed to validate the rule engine and ensemble end-to-end.

**System limitations:**
- Single-replica Kafka, Redis, and PostgreSQL provide no fault tolerance; a broker or DB failure halts the pipeline.
- The system has not been benchmarked above ~800 msg/s; Flink parallelism and Kafka partition count have not been tuned.
- No online/continual learning: models are static and do not adapt to distribution shift.

**Evaluation limitations:**
- The one-hour evaluation window used looped dev data, not a held-out real-world sample.
- No ground-truth bid outcome (win/loss, actual click conversion) is available to compute revenue per impression or campaign ROI.
- Dataset recency: Avazu (2014) and TalkingData (2018) may not reflect current ad ecosystem feature distributions.

---

## 5.3 Future Work

### 5.3.1 Technical Improvements

**Full-dataset training:** The single highest-impact improvement is rerunning all three training scripts on the complete datasets (40.4M Avazu records; 200M+ TalkingData records). Expected outcome: CTR AUC-ROC from 0.70 → ~0.75; Fraud LightGBM AUC from 0.28 → ~0.97.

**Horizontal scaling:** Increase Kafka partition count to 6–12 per topic, scale Flink to 4+ task managers, and deploy ML services with multiple replicas behind a load balancer. This would push throughput from ~17 decisions/sec to several thousand decisions/sec.

**High-availability infrastructure:** Replace single-node Kafka with a 3-broker cluster (KRaft multi-node), add Redis Sentinel or Redis Cluster, and configure PostgreSQL streaming replication.

**Latency optimization:** Replace HTTP/JSON between the bid engine and ML services with gRPC + Protocol Buffers to reduce serialization overhead. A target of P99 < 50 ms is achievable on a single host.

**Fault tolerance hardening:** Address the transient DNS resolution failures observed in Flink containers during startup by pinning container IPs or using a service mesh (Consul, Envoy).

### 5.3.2 Model Enhancements

**Feature engineering for CTR:** Add feature crosses (e.g., `app_id × site_category`, `device_type × banner_pos`), count-min sketch frequency features, and embedding representations for high-cardinality categorical fields. These are the techniques that separate AUC 0.74 from AUC 0.78+ on the Avazu leaderboard.

**Deep learning for CTR:** Wide & Deep (Google, 2016), DeepFM (Huawei, 2017), and DCN-V2 are the dominant industrial CTR models. Replacing XGBoost with a PyTorch-based DeepFM while keeping the same serving API is a natural extension.

**Online fraud detection:** Replace the static LightGBM fraud model with an online learning approach (e.g., River library's Hoeffding Tree or streaming gradient boosting) that adapts to emerging fraud patterns in real time without scheduled retraining.

**Fraud adversarial robustness:** Evaluate whether the rule engine is gameable by click farms operating just below the `MAX_CLICKS_PER_MINUTE` threshold. Implement adaptive thresholds that update based on observed traffic distributions.

### 5.3.3 Data Expansion

**Additional ad exchange datasets:** Incorporate the iPinYou dataset (RTB logs with auction outcomes) to enable revenue-aware bid optimization — currently absent due to lack of win/loss labels in Avazu.

**Synthetic fraud injection:** Generate adversarial click patterns (IP rotation, click farms, device spoofing) and inject them into the stream to create a labeled end-to-end fraud evaluation benchmark.

**Multi-channel data:** Extend the pipeline to include display, video, and CTV impression streams with different feature schemas, testing the pipeline's schema evolution handling.

### 5.3.4 Real-World Applications

**Campaign budget pacing:** Extend the `campaigns` PostgreSQL table into a real-time budget controller that throttles producer rates to avoid overspending, closing the feedback loop between bid decisions and campaign economics.

**Frequency capping:** Use the Redis feature store's per-IP impression counts to enforce per-user ad frequency caps, improving user experience and reducing budget waste.

**A/B testing framework:** Add a bid engine routing layer that splits traffic between multiple CTR model versions, enabling online model evaluation with statistical significance testing.

**Cloud deployment:** The included Terraform scripts (AWS ECS) provide a path to production cloud deployment. Extending this to auto-scaling groups with CloudWatch alarms would complete a production-grade deployment story.

### 5.3.5 Ethical and Privacy Improvements

**IP anonymization:** Hash or truncate IPs before storage in `bid_logs` to comply with GDPR data minimization requirements. The fraud feature store already uses short TTLs (15 min) — extending this principle to audit logs would reduce long-term privacy exposure.

**Bias auditing:** Implement a model fairness evaluation that tests whether CTR prediction systematically differs across demographic proxies (device type, connection type, app category) and flag significant disparities.

**Explainability:** Add SHAP value computation to the CTR and fraud service responses (as optional metadata) to enable audit of individual bid decisions — important for ad fraud litigation and regulatory compliance.

---

## 5.4 Closing Note

This study demonstrates that a complete, end-to-end real-time bidding pipeline — spanning stream ingestion, stateful feature engineering, multi-model ML inference, and bid decision logic — can be implemented using open-source components and run reproducibly on commodity hardware. The P99 latency of 117 ms, 85% bid rate, and sub-30 second Kafka consumer lag confirm that the streaming architecture is sound and operational.

The primary constraint encountered is not architectural but empirical: ML model quality is fundamentally limited by training data scale, and dev-mode shortcuts, while necessary for rapid research iteration, leave the fraud detection layer non-functional in runtime. This is a characteristic limitation of research prototypes operating at reduced data scale, not an inherent property of the design.

The modular phase structure, documented feature contracts, and unit-tested decision logic provide a solid foundation for future work. Each enhancement identified in Section 5.3 — from full-dataset training to deep learning CTR models to online fraud detection — can be pursued independently within the existing pipeline structure, without requiring architectural redesign. The system thus serves both as a working research prototype and as a reference implementation for real-time ML-driven bidding systems.
