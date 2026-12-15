FROM python:3.8

WORKDIR /app

# Dependencies are installed at image build time, so the running container needs no network.
# For a fully offline build, run `pip download -r requirements.txt -d wheels/` once and
# replace the pip line with: pip install --no-index --find-links=wheels -r requirements.txt
COPY requirements.txt /app/
RUN pip install --no-cache-dir -r requirements.txt

COPY process-script/process_stream.py /app/

# Metaflow needs a user name and a writable local datastore inside the container.
ENV USERNAME=metaflow \
    METAFLOW_DEFAULT_DATASTORE=local \
    METAFLOW_DEFAULT_METADATA=local \
    PYTHONUNBUFFERED=1

CMD ["python", "process_stream.py", "run"]
