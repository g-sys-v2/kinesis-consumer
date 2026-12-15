FROM python:3.8

WORKDIR /app

# Dependencies are installed at image build time, so the running container needs no network.
# For a fully offline build, run `pip download -r requirements.txt -d wheels/` once and
# replace the pip line with: pip install --no-index --find-links=wheels -r requirements.txt
COPY requirements.txt /app/
RUN pip install --no-cache-dir -r requirements.txt

COPY reader-script/read_output_sample.py /app/

CMD ["python", "read_output_sample.py", "run"]
