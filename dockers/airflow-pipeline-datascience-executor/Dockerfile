FROM public.ecr.aws/docker/library/python:3.10.4-slim-bullseye
###################################################
# Install APT dependencies                        #
###################################################
RUN apt-get update

RUN apt-get -y install openssh-client git

RUN mkdir -p -m 0600 ~/.ssh && ssh-keyscan bitbucket.org >> ~/.ssh/known_hosts

COPY . .

RUN --mount=type=ssh python3 -m pip install -r requirements.txt

CMD ["echo", "Please provide one of the following scripts to run: dei.dei"]

