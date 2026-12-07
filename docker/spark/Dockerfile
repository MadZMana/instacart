# Satu image untuk Spark Master, Worker, dan JupyterLab
# -> versi Spark & Python di driver dan executor dijamin sama.
FROM apache/spark:4.1.4-scala2.13-java21-python3-ubuntu

USER root

RUN pip3 install --no-cache-dir \
      "numpy>=2.0,<2.3" "pandas>=2.2,<2.3" "pyarrow>=19,<21" \
      "scipy>=1.13,<1.16" "matplotlib>=3.9,<3.11" "seaborn==0.13.2" \
      "jupyterlab>=4.4,<4.5" ipykernel ipywidgets

# PySpark dari SPARK_HOME supaya `import pyspark` langsung jalan di Jupyter
RUN SITE=$(python3 -c 'import site; print(site.getsitepackages()[0])') && \
    echo "/opt/spark/python" > $SITE/pyspark.pth && \
    ls /opt/spark/python/lib/py4j-*-src.zip >> $SITE/pyspark.pth

# user 1000 = kuro di host, agar file notebook yang dibuat Jupyter bisa diedit langsung
RUN useradd -u 1000 -m -s /bin/bash kuro && mkdir -p /opt/spark/conf /home/kuro/work && \
    chown -R kuro:kuro /home/kuro

COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf

ENV PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    PATH=/opt/spark/bin:$PATH

USER spark
