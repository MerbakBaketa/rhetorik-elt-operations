FROM public.ecr.aws/docker/library/python:3.9.13-slim-buster

###################################################
# Install APT dependencies                        #
###################################################
RUN apt-get update
RUN apt-get install -y curl

###################################################
# Install python dependencies                     #
###################################################
# AWS dependencies
RUN python3 -m pip install boto3 botocore~=1.21.48 requests_aws4auth
# File management dependencies
RUN python3 -m pip install smart_open
# Snowflake dependencies
RUN python3 -m pip install asn1crypto==1.5.1 certifi==2021.10.8 cffi==1.15.0 charset-normalizer==2.0.12 \
    cryptography==36.0.2 idna==3.3 oscrypto==1.3.0 pycparser==2.21 pycryptodomex==3.14.1 PyJWT==2.3.0 \
    pyOpenSSL==21.0.0 pytz==2022.1 requests==2.27.1 six==1.16.0 urllib3==1.26.9 snowflake-connector-python==2.7.7

# TO BUILD: docker build -t airflow-pipeline-base-image -t ENTER_ACCOUNT_NUMBER_HERE.dkr.ecr.eu-west-1.amazonaws.com/airflow-pipeline-base-image:0.0 -t ENTER_ACCOUNT_NUMBER_HERE.dkr.ecr.eu-west-1.amazonaws.com/airflow-pipeline-base-image:latest ./
# To LOGIN TO ECR: aws ecr get-login-password --region eu-west-1 | docker login --username AWS --password-stdin "ENTER_ACCOUNT_NUMBER_HERE.dkr.ecr.eu-west-1.amazonaws.com"
# TO DEPLOY IN DEV (latest): docker push ENTER_ACCOUNT_NUMBER_HERE.dkr.ecr.eu-west-1.amazonaws.com/airflow-pipeline-base-image:0.0
# TO DEPLOY IN DEV (latest): docker push ENTER_ACCOUNT_NUMBER_HERE.dkr.ecr.eu-west-1.amazonaws.com/airflow-pipeline-base-image:latest
