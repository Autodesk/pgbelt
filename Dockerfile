ARG PYTHON_VERSION=3.13

# The dependency manifest without the project's own version: every release
# bumps it in pyproject.toml, and the dependencies don't depend on it, so a
# release reuses the dependency layer below (STOPS-8392).
FROM python:${PYTHON_VERSION}-slim AS manifest
WORKDIR /src
COPY pyproject.toml poetry.lock ./
RUN sed -i '0,/^version = ".*"$/s//version = "0.0.0"/' pyproject.toml

FROM python:${PYTHON_VERSION}-slim
ENV VIRTUAL_ENV=/opt/venv
ENV POETRY_HOME=/opt/poetry
ENV PATH="$POETRY_HOME/bin:$VIRTUAL_ENV/bin:$PATH"

RUN set -e \
    && apt-get -y update

RUN apt-get -y install \
    postgresql-client \
    gcc

RUN set -e \
    && python -m venv $POETRY_HOME \
    && $POETRY_HOME/bin/pip install poetry poetry-dynamic-versioning

RUN python -m venv $VIRTUAL_ENV

# Dependencies first, so a source change or a release reuses this layer
# (STOPS-8392). The real pyproject.toml comes in with the source.
WORKDIR /opt/pgbelt
COPY --from=manifest /src/pyproject.toml /src/poetry.lock ./
RUN pip install --upgrade pip \
    && poetry install --no-root

COPY ./ /opt/pgbelt
RUN poetry install --only-root
