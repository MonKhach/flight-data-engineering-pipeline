FROM apache/spark:3.5.0

USER root
WORKDIR /app

ENV SPARK_HOME=/opt/spark
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
ENV PATH=$SPARK_HOME/bin:$PATH

RUN apt-get update && apt-get install -y python3-pip && rm -rf /var/lib/apt/lists/*

RUN python3 -m pip install --no-cache-dir streamlit pandas plotly

COPY app.py /app/app.py

EXPOSE 8501

CMD ["python3", "-m", "streamlit", "run", "/app/app.py", "--server.address=0.0.0.0", "--server.port=8501"]