#!/bin/bash
# Cloud-init bootstrap for DigitalOcean Spark droplets (master or worker).
# Placeholders __ROLE__, __MASTER_IP__ and S3 settings are substituted by scripts/do_deploy.py
set -euo pipefail

ROLE="__ROLE__"
MASTER_IP="__MASTER_IP__"
S3_KEY="__S3_KEY__"
S3_SECRET="__S3_SECRET__"
S3_ENDPOINT="__S3_ENDPOINT__"
SPARK_VERSION="3.5.10"

export DEBIAN_FRONTEND=noninteractive
apt-get update -y
apt-get install -y -o Dpkg::Options::="--force-confdef" -o Dpkg::Options::="--force-confold" \
  openjdk-17-jre-headless python3 python3-numpy python3-setuptools python3-pip python3-venv \
  curl wget tar ufw

if [ ! -d /opt/spark ]; then
  cd /opt
  curl -fsSL -o /tmp/spark.tgz "https://dlcdn.apache.org/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz"
  tar -xzf /tmp/spark.tgz -C /opt
  mv "/opt/spark-${SPARK_VERSION}-bin-hadoop3" /opt/spark
  rm -f /tmp/spark.tgz
fi

# Hadoop S3A jars for DigitalOcean Spaces
if [ ! -f /opt/spark/jars/hadoop-aws-3.3.4.jar ]; then
  curl -fsSL -o /opt/spark/jars/hadoop-aws-3.3.4.jar "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar"
  curl -fsSL -o /opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar "https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar"
fi

# DigitalOcean metadata returns the VPC private IP (eth1); hostname -I lists the
# legacy private IP first, so ask the metadata service and fall back if unavailable.
PRIVATE_IP=$(curl -s -m 5 http://169.254.169.254/metadata/v1/interfaces/private/0/ipv4/address || true)
if ! echo "$PRIVATE_IP" | grep -qE '^10\.'; then
  PRIVATE_IP=$(hostname -I | tr ' ' '\n' | grep -E '^10\.114\.' | head -1)
fi

cat > /opt/spark/conf/spark-env.sh <<EOF
export SPARK_LOCAL_IP=${PRIVATE_IP}
export SPARK_MASTER_HOST=${PRIVATE_IP}
export SPARK_WORKER_CORES=2
export SPARK_WORKER_MEMORY=3g
export SPARK_DAEMON_MEMORY=512m
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
EOF
chmod +x /opt/spark/conf/spark-env.sh

cat > /opt/spark/conf/spark-defaults.conf <<EOF
spark.hadoop.fs.s3a.impl                    org.apache.hadoop.fs.s3a.S3AFileSystem
spark.hadoop.fs.s3a.endpoint                ${S3_ENDPOINT}
spark.hadoop.fs.s3a.access.key              ${S3_KEY}
spark.hadoop.fs.s3a.secret.key              ${S3_SECRET}
spark.hadoop.fs.s3a.path.style.access       true
spark.hadoop.fs.s3a.connection.ssl.enabled  true
spark.hadoop.fs.s3a.aws.credentials.provider org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider
spark.executor.memory                       2500m
spark.executor.cores                        2
spark.driver.memory                         2g
spark.sql.shuffle.partitions                32
EOF

if [ "$ROLE" = "master" ]; then
  cat >> /opt/spark/conf/spark-defaults.conf <<EOF
spark.driver.host                          ${PRIVATE_IP}
spark.driver.bindAddress                   0.0.0.0
EOF
  /opt/spark/sbin/start-master.sh
else
  cat >> /opt/spark/conf/spark-defaults.conf <<EOF
spark.master                                spark://${MASTER_IP}:7077
EOF
  /opt/spark/sbin/start-worker.sh "spark://${MASTER_IP}:7077"
fi

# Firewall: SSH + Streamlit from anywhere, everything from the private VPC
ufw default deny incoming || true
ufw default allow outgoing || true
ufw allow 22/tcp || true
ufw allow 8501/tcp || true
ufw allow from 10.0.0.0/8 || true
ufw --force enable || true

touch /opt/spark/READY
