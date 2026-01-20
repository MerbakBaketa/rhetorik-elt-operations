FROM public.ecr.aws/docker/library/python:3.10.4-slim-bullseye
###################################################
# Install APT dependencies                        #
###################################################
USER root

RUN apt-get update

RUN apt install -y  nodejs npm

RUN apt-get -y install awscli

RUN mkdir /datacliniq-assets

# Declare build arguments
ARG AWS_ACCESS_KEY_ID
ARG AWS_SECRET_ACCESS_KEY

# Set environment variables with build arguments
ENV AWS_ACCESS_KEY_ID=$AWS_ACCESS_KEY_ID
ENV AWS_SECRET_ACCESS_KEY=$AWS_SECRET_ACCESS_KEY

RUN npm install -y elasticdump -g

RUN echo '{"query": {"match_all": {}}}' > contact_search.json

RUN apt-get -y install openssh-client git

RUN mkdir -p -m 0600 ~/.ssh && ssh-keyscan bitbucket.org >> ~/.ssh/known_hosts



COPY . .

RUN --mount=type=ssh python3 -m pip install -r requirements.txt

CMD ["echo", "Please provide one of the following scripts to run: rhetorik.scripts.download, rhetorik.scripts.transfer_to_s3 or rhetorik.scripts.indexer"]


###################################################
# Run Instructions                                #
###################################################
# There are multiple CMD's that can be passed to image:
#### python3 -m rhetorik.scripts.download --> download from snowflake to efs or local
#### python3 -m rhetorik.scripts.transfer_to_s3 --> upload to S3 from local / SFTP / URL
#
#### If image is run from ECSOperator:
######## use ContinerOverride.command parameter to specify which script to run
######## pass env variables with ContinerOverride.environment
######## define secrets (snowflake password / account) when creating ECS cluster with ContainerDefinition.secrets: https://docs.aws.amazon.com/AmazonECS/latest/developerguide/specifying-sensitive-data-secrets.html
#
#### If image is run from DockerOperator:
######## use Command parameter to specify which script to run
