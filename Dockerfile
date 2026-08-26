# syntax=docker/dockerfile:1.7

FROM python:3.11-slim-bookworm AS python-base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src:/app \
    QUANT_PROJECT_ROOT=/app

WORKDIR /app

RUN apt-get update \
    && apt-get install --no-install-recommends -y \
        bash \
    && rm -rf /var/lib/apt/lists/*

COPY pyproject.toml README.md ./
COPY src ./src

RUN python -m pip install --no-cache-dir .


FROM python:3.11-slim-bookworm AS rust-builder

WORKDIR /app

RUN apt-get update \
    && apt-get install --no-install-recommends -y \
        build-essential \
        curl \
        pkg-config \
    && rm -rf /var/lib/apt/lists/*

RUN curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs \
    | sh -s -- -y --profile minimal

ENV PATH=/root/.cargo/bin:${PATH}

COPY rust ./rust

RUN --mount=type=cache,id=research-framework-cargo-registry,target=/root/.cargo/registry \
    --mount=type=cache,id=research-framework-cargo-git,target=/root/.cargo/git \
    --mount=type=cache,id=research-framework-cargo-target,target=/app/rust/extractors/target \
    python -m pip install --no-cache-dir "maturin>=1.7,<2" \
    && mkdir -p /wheelhouse \
    && maturin build --release --features python \
        --manifest-path rust/extractors/crates/extract_pt/Cargo.toml \
        --out /wheelhouse \
    && maturin build --release --features python \
        --manifest-path rust/extractors/crates/extract_ob/Cargo.toml \
        --out /wheelhouse


FROM python-base AS runtime

COPY --from=rust-builder /wheelhouse /wheelhouse
RUN python -m pip install --no-cache-dir /wheelhouse/*.whl \
    && rm -rf /wheelhouse

COPY bootstrap_path.py ./
COPY 0*.py ./
COPY active_declarations ./active_declarations
COPY scripts ./scripts

CMD ["python", "--version"]


FROM python-base AS dev

COPY bootstrap_path.py ./
COPY 0*.py ./
COPY active_declarations ./active_declarations
COPY scripts ./scripts
COPY tests ./tests
COPY containers ./containers
COPY .env.example ./

RUN python -m pip install --no-cache-dir ".[dev]"

COPY --from=rust-builder /wheelhouse /wheelhouse
RUN python -m pip install --no-cache-dir /wheelhouse/*.whl \
    && rm -rf /wheelhouse

ENTRYPOINT ["bash"]
CMD ["-l"]
