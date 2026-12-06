# Local functional-rehearsal image only; production images stay service-specific.
FROM python:3.12-slim
WORKDIR /workspace
RUN pip install --no-cache-dir uv==0.4.20
COPY pyproject.toml uv.lock /workspace/
COPY libs /workspace/libs
COPY services /workspace/services
RUN uv sync --frozen
ENV PATH="/workspace/.venv/bin:$PATH" PYTHONDONTWRITEBYTECODE=1
