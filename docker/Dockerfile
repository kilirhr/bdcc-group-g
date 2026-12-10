FROM python:3.12-slim-bookworm
WORKDIR /app
COPY --chmod=644 validate_sources.py .
ENTRYPOINT ["python", "/app/validate_sources.py"]
CMD ["--input-dir", "/input", "--output-dir", "/output", "--run", "initial"]
