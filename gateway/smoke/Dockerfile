# A Flight SQL client, as any SQL tool would connect, for the gateway smoke tests.
FROM python:3.12.16-slim
RUN pip install --no-cache-dir adbc-driver-flightsql==1.13.0 pyarrow==26.0.1
COPY smoke_test.py drain_test.py /
CMD ["python", "/smoke_test.py"]
