FROM python:3.12-slim

WORKDIR /seed

COPY requirements.txt /seed/
RUN pip install --no-cache-dir -r requirements.txt

COPY generate_accounts.py /seed/

ENV PYTHONUNBUFFERED=1

ENTRYPOINT ["python", "/seed/generate_accounts.py"]
CMD ["--out-dir", "/data"]
