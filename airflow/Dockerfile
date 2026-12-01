# Airflow 3.4 image + a separate Python venv for our pipeline code.
# Our pinned packages live in their own venv, so they never clash with Airflow's packages.
FROM apache/airflow:3.4.0

COPY requirements.txt /tmp/requirements.txt

# 1. Create the venv.  2. Install our exact package versions (PIP_USER=false is needed
#    because the Airflow image sets PIP_USER=true, which does not work inside a venv).
# 3. A .pth file adds /opt/project to the venv's import path, so "import src" works.
RUN python -m venv /home/airflow/dq-venv \
 && PIP_USER=false /home/airflow/dq-venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt \
 && echo "/opt/project" > "$(/home/airflow/dq-venv/bin/python -c 'import site; print(site.getsitepackages()[0])')/dq_project.pth"
