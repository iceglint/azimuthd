# Use one base in both stages. Release builders may supply the approved
# platform-independent image digest as PYTHON_BASE; local builds keep the tag.
ARG PYTHON_BASE=python:3.12-slim
FROM ${PYTHON_BASE} AS wheel
WORKDIR /build
COPY pyproject.toml README.md LICENSE ./
COPY scripts/hatch_public_members.py scripts/package_members.py scripts/public-members.txt ./scripts/
COPY src ./src
RUN pip wheel --no-deps --wheel-dir /wheel .

FROM ${PYTHON_BASE}
ARG CORTEX_EXTRAS=
RUN groupadd --gid 10001 cortex && useradd --uid 10001 --gid 10001 --create-home cortex \
    && install -d -m 0700 -o cortex -g cortex /var/lib/cortex
RUN --mount=type=bind,from=wheel,source=/wheel,target=/wheel \
    pip install --no-cache-dir "$(ls /wheel/azimuthd-*.whl)${CORTEX_EXTRAS:+[$CORTEX_EXTRAS]}"
COPY --chmod=0755 deploy/standalone/container-start /usr/local/bin/cortex-container-start
ENV CORTEX_DATA_DIR=/var/lib/cortex CORTEX_CONFIG=/var/lib/cortex/config.json PYTHONUNBUFFERED=1
USER 10001:10001
RUN test "$(id -u)" = 10001
WORKDIR /var/lib/cortex
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s CMD ["python", "-c", "import json, subprocess, sys; p = subprocess.run(['azimuthctl', 'doctor', '--json'], capture_output=True); sys.exit(0 if p.returncode == 0 and json.loads(p.stdout)['api_reachable'] else 1)"]
ENTRYPOINT ["cortex-container-start"]
CMD ["serve"]
