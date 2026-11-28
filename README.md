<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/brand/hero-dark.webp">
    <img src="docs/brand/hero-light.webp" alt="Speech analytics, contract first: from call audio to redacted, structured insight in auditable stages. Beside the words, an illustration of a headset and a sound wave flowing through four stage boxes (time, a shield, speech, a table) into an insight card with a small chart and one redacted value." width="100%">
  </picture>
</p>

<h1 align="center">Speech Analytics Lakehouse (Databricks, Contract-First)</h1>

<h3 align="center">Turns recorded support calls into redacted turns, speech metrics and taxonomy-labelled call insights, for analytics teams on Databricks.</h3>
<p align="center"><em>Contract-first: the 16-stage DAG, the taxonomies and the no-raw-text rule are checked in CI, without a workspace.</em></p>

<p align="center"><a href="#local-validation"><b>Run the contract checks, then the smoke test</b></a> &nbsp;·&nbsp; <a href="docs/16_validation_record.md"><b>Check what was actually validated</b></a></p>

<p align="center">
  <a href="https://github.com/soulipaco/speechanalytics-databricks-pipeline/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/soulipaco/speechanalytics-databricks-pipeline/ci.yml?branch=main&label=CI&style=flat-square&labelColor=1e2a32" alt="CI status"></a>
  <a href="docs/16_validation_record.md"><img src="https://img.shields.io/badge/status-prototype-9a4b6e?style=flat-square&labelColor=1e2a32" alt="Status: working prototype, no Databricks run recorded"></a>
  <a href="workflows/full_job.json"><img src="https://img.shields.io/badge/DAG-16_stages-9a4b6e?style=flat-square&labelColor=1e2a32&logo=databricks&logoColor=white" alt="16-stage Databricks workflow DAG"></a>
  <a href="tests/test_repository_contracts.py"><img src="https://img.shields.io/badge/contract_tests-5-9a4b6e?style=flat-square&labelColor=1e2a32" alt="5 contract tests"></a>
  <a href=".github/workflows/ci.yml"><img src="https://img.shields.io/badge/Python-3.11-9a4b6e?style=flat-square&labelColor=1e2a32&logo=python&logoColor=white" alt="Python 3.11"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/licence-MIT-9a4b6e?style=flat-square&labelColor=1e2a32" alt="MIT licence"></a>
</p>

> **Maturity: working prototype.** Deterministic local contracts and CI cover
> compilation, workflows, taxonomies, schema privacy, and the synthetic sample
> path. No successful Databricks pipeline run is claimed yet.

<table>
  <tr>
    <td width="33%" valign="top"><b>Executed</b><br><sub>Locally and in CI on Python 3.11: all 16 notebook sources compile; both workflow templates keep the canonical 16-stage linear DAG with Git-source paths; the four taxonomies parse with unique labels; the gold insights schema holds no raw-text column; the synthetic WAV fixture is deterministic. Five contract tests, plus a Gitleaks scan in CI.</sub></td>
    <td width="34%" valign="top"><b>Not executed, and it says so</b><br><sub>No Databricks job has been run: no successful pipeline execution is recorded. The WAV fixture is synthetic tones, not speech, so transcription, redaction quality and LLM insights are not evidenced. The templates still need workspace compute and existing Unity Catalog resources.</sub></td>
    <td width="33%" valign="top"><b>Not claimed</b><br><sub>Not released and not production-ready. No compliance certification (SOC2, ISO, HIPAA) and no legal advice. An LLM check for leftover PII is a secondary signal, never the primary control.</sub></td>
  </tr>
</table>

## What this repo is
This repository contains a Databricks-native speech analytics pipeline implemented as notebook-source Python scripts.

Design principles:
- Contract-first tables (`docs/03_data_model.md`)
- Idempotent reruns (`sample | incremental | full`)
- Per-call failure isolation
- Operational auditability via `ops_file_status` and `ops_pipeline_runs`

## Demo / Portfolio Mode
- No real customer data is included in this repository.
- Notebooks are notebook-source scripts; execution requires a Databricks workspace with Unity Catalog (`catalog`/`schema`) and a readable Volume containing WAV files.
- Run instructions are in `docs/13_how_to_run.md`.
- A deterministic, non-speech WAV fixture can be generated from `samples/` to
  validate ingestion without customer audio.
- Security posture: no raw transcript text is persisted in gold outputs; downstream insights use hashed references (for example `chunk_text_hash`) plus structured summaries.

## 60-second tour
- Foundation 01-08 converts raw audio into aligned, redacted, analytics-safe turns with run-level traceability.
- Insights 01-08 builds metrics, chunking/embedding/RAG assets, and consolidated call-level speech insights.
- The pipeline is contract-first: data model, workflow stages, and ops semantics are explicitly documented and versioned.

Best entry points:
1. `docs/02_architecture.md`
2. `docs/03_data_model.md`
3. `docs/04_workflows.md`
4. `docs/13_how_to_run.md`
5. `docs/16_validation_record.md`

If you only read one notebook: `notebooks/insights/insights_07_llm_consolidate_call_insights.py`, because it shows taxonomy-constrained call-level synthesis and final gold output shaping in one stage.

## How it works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/how-it-works-dark.svg">
  <img src="docs/img/how-it-works-light.svg" alt="The 16 contracted stages grouped into six phases. Foundation (stages 01 to 08) lands WAV files from a Unity Catalog Volume, turns speech into diarized and transcribed turns, then redacts PII with Presidio, regex rules and a residual scan before translating only the redacted text, and publishes gold_turns_redacted and the optional gold_turns_translated; that redaction step is the PII boundary. Insights (stages 01 to 08) re-reads the redacted turns, so re-analysis never re-runs ASR: it computes talk time, silence and overlap and loads four taxonomies, chunks, embeds and indexes the text for retrieval, then extracts taxonomy-constrained LLM labels, consolidates one row per call and applies quality gates, publishing gold_conversation_metrics and gold_speech_insights with 12 raw-text column names barred. Every stage writes to ops_pipeline_runs and ops_file_status. Five contract tests in CI check the stage order, Git paths, taxonomies, privacy guard and WAV fixture, and no Databricks run of the pipeline is recorded yet." width="100%">
</picture>

**The redaction stage is the boundary.** Everything after it reads redacted text:
translation runs on redacted turns only, chunk-level LLM extraction stores hashed chunk
references (`chunk_text_hash`) rather than chunk text, and the final quality gate fails
the run if a transcript-like column appears in `gold_speech_insights`. The picture shows
the design as contracted in [`docs/02_architecture.md`](docs/02_architecture.md) and
[`docs/05_security_and_pii.md`](docs/05_security_and_pii.md); it is drawn by
[`docs/brand/build.py`](docs/brand/build.py) from the stage list and guards that CI checks.

## Local validation

The repository includes executable contract checks that do not require a
Databricks workspace.

1. Review architecture and contracts:
   - `docs/02_architecture.md`
   - `docs/03_data_model.md`
   - `docs/04_workflows.md`
2. Review notebook implementations:
   - `notebooks/foundation/`
   - `notebooks/insights/`
3. Run the same checks used by CI:

   ```bash
   python -m pip install -r requirements-dev.txt
   python -m compileall -q notebooks samples tools tests
   python tools/validate_repo.py
   python -m unittest discover -s tests -v
   ```

These checks validate the 16-stage DAG, Git-source paths, required job
parameters, taxonomy shapes and uniqueness, final-schema privacy guards, and a
deterministic WAV fixture. They do not substitute for a Databricks run.

## How to run
First-run execution guidance is documented in:
- `docs/13_how_to_run.md`

Both workflow templates use relative notebook paths from this public Git
repository. Override the `catalog`, `schema`, and `volume_root` job parameters
together for the target workspace; no personal `/Repos/<user>` edit is needed.

For a confidential-data-free ingestion fixture:

```bash
python samples/generate_synthetic_wav.py --output samples/generated/synthetic_support_call.wav
```

## Quick start smoke test (no external services)
Run these stages in order:

Foundation:
1. `foundation_01_ingest_audio`
2. `foundation_02_preprocess_audio`
3. `foundation_03_diarize_audio`
4. `foundation_04_transcribe_audio`
5. `foundation_05_align_turns`
6. `foundation_06_redact_pii`
7. `foundation_08_publish_and_finalize`

Insights:
1. `insights_01_compute_conversation_metrics`
2. `insights_02_load_taxonomies_to_dim_tables`
3. `insights_03_build_text_chunks`
4. `insights_08_quality_gates_and_finalize`

Recommended smoke-test kill switches:
- `enable_preprocess_audio=false`
- `enable_diarization=false` (or keep fallback enabled)
- `enable_translation=false`
- `translation_enabled=false`
- `enable_embeddings=false`
- `enable_rag_index=false`
- `enable_llm=false`
- `enable_llm_consolidation=false`
- `enable_quality_gates=true` and `allow_warn=true`

## Pipeline overview

### Foundation 01–08 (implemented)
1. `foundation_01_ingest_audio.py`
2. `foundation_02_preprocess_audio.py`
3. `foundation_03_diarize_audio.py`
4. `foundation_04_transcribe_audio.py`
5. `foundation_05_align_turns.py`
6. `foundation_06_redact_pii.py`
7. `foundation_07_translate_turns.py`
8. `foundation_08_publish_and_finalize.py`

### Insights 01–08 (implemented)
1. `insights_01_compute_conversation_metrics.py`
2. `insights_02_load_taxonomies_to_dim_tables.py`
3. `insights_03_build_text_chunks.py`
4. `insights_04_embed_chunks.py`
5. `insights_05_build_vector_search_rag_index.py`
6. `insights_06_llm_extract_chunk_insights.py`
7. `insights_07_llm_consolidate_call_insights.py`
8. `insights_08_quality_gates_and_finalize.py`

## Data products
- `gold_turns_redacted`
- `gold_turns_translated` (optional)
- `gold_conversation_metrics`
- `gold_speech_insights`

## Safety policy
- No raw transcript text is intended in downstream Insights outputs.
- LLM chunk extraction uses hashed chunk references (`chunk_text_hash`) and controlled fields.
- Redacted text is the compliance-safe default surface.
- Never commit secrets or private credentials.

## Where to look
- Architecture: `docs/02_architecture.md`
- Data model contracts: `docs/03_data_model.md`
- Workflow/DAG and stage semantics: `docs/04_workflows.md`
- Taxonomies: `taxonomies/contact_drivers.yml`, `taxonomies/issues.yml`, `taxonomies/intents.yml`, `taxonomies/emotions.yml`

## Known issues
- Live Databricks execution remains unverified; the project therefore remains a
  prototype rather than a released or production-ready system.
- The workflow templates still require workspace-specific compute selection and
  existing Unity Catalog resources.
- Non-blocking warning: `notebooks/insights/insights_06_llm_extract_chunk_insights.py` uses `DELETE + INSERT` for `ops_pipeline_runs` where most notebooks use `MERGE`.

## The stack

| | Its part here |
|---|---|
| ![Databricks](https://img.shields.io/badge/Databricks-Workflows_·_Unity_Catalog-FF3621?style=flat-square&logo=databricks&logoColor=white) | The target platform: two job templates (`workflows/`) read the notebooks from Git; WAV files sit in a Unity Catalog Volume; the tables are Delta. |
| ![PySpark](https://img.shields.io/badge/PySpark-notebooks-E25A1C?style=flat-square&logo=apachespark&logoColor=white) | All 16 notebook-source stages: reads, upserts and the ops tables. |
| ![Whisper](https://img.shields.io/badge/Whisper-ASR-1e2a32?style=flat-square) ![pyannote](https://img.shields.io/badge/pyannote-diarization-1e2a32?style=flat-square) | Optional backends for transcription (`faster-whisper` or `openai-whisper`, Foundation 04) and diarization (Foundation 03, which has a fallback). |
| ![Presidio](https://img.shields.io/badge/Presidio-PII_redaction-1e2a32?style=flat-square) | PII detection and anonymization in Foundation 06, alongside regex rules and a residual scan. |
| ![Hugging Face](https://img.shields.io/badge/Hugging_Face-translation_·_embeddings-FFD21E?style=flat-square&logo=huggingface&logoColor=black) | Local backends for translation (`transformers`, Foundation 07) and chunk embeddings (`sentence-transformers` or `transformers`, Insights 04). |
| ![MLflow](https://img.shields.io/badge/MLflow-serving_endpoints-0194E2?style=flat-square&logo=mlflow&logoColor=white) ![Vector Search](https://img.shields.io/badge/Vector_Search-RAG-FF3621?style=flat-square&logo=databricks&logoColor=white) | Databricks serving endpoints through `mlflow.deployments` for translation, embeddings and LLM calls; Databricks Vector Search for retrieval (Insights 05/06). An OpenAI-compatible or HTTP backend can stand in for the LLM. |
| ![PyYAML](https://img.shields.io/badge/PyYAML-taxonomies-1e2a32?style=flat-square) | The four taxonomies (`taxonomies/*.yml`) and their validation. |
| ![GitHub Actions](https://img.shields.io/badge/GitHub_Actions-CI-2088FF?style=flat-square&logo=githubactions&logoColor=white) ![Gitleaks](https://img.shields.io/badge/Gitleaks-secret_scan-1e2a32?style=flat-square) | Compilation, `tools/validate_repo.py` and the five contract tests on every push to `main` and every pull request, plus a full-history secret scan. |

The diagram above is drawn by [`docs/brand/build.py`](docs/brand/build.py) (`python docs/brand/build.py`), which reads the stage list, taxonomy count and privacy guard from `tools/validate_repo.py` and the test count from `tests/`, so it cannot drift from what CI checks.
