# Build from repository directory nifi-processors/:
#   docker build -f sim_server/Dockerfile -t triton-sim-server .
FROM python:3.13-slim-bookworm

WORKDIR /app

COPY sim_server/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY sim_server/triton_sim ./triton_sim
COPY sim_server/config.example.yaml ./config.example.yaml
COPY upload ./upload

ENV PYTHONPATH=/app/upload:/app
ENV SIM_CONFIG=/app/config.example.yaml

EXPOSE 8765

CMD ["python3", "-m", "triton_sim.main", "-v", "--start-running"]