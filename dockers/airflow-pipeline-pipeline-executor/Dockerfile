FROM public.ecr.aws/docker/library/python:3.10.4-slim-bullseye


# Declare build arguments
ARG AWS_ACCESS_KEY_ID
ARG AWS_SECRET_ACCESS_KEY

# Set environment variables with build arguments
ENV AWS_ACCESS_KEY_ID=$AWS_ACCESS_KEY_ID
ENV AWS_SECRET_ACCESS_KEY=$AWS_SECRET_ACCESS_KEY


###################################################
# Install build and git dependencies              #
###################################################
RUN apt-get update
RUN apt-get install -y python3-pip build-essential git apt-utils openssh-client git curl awscli

##################################################
# Install Libpostal dependencies                 #
##################################################

WORKDIR /
RUN mkdir /datadir_postal
RUN apt-get install -y curl autoconf automake libtool pkg-config
RUN git clone https://github.com/openvenues/libpostal --depth 1
WORKDIR /libpostal
# Checkout the last known valid git version
RUN git checkout 8f2066b1d30f4290adf59cacc429980f139b8545
RUN ./bootstrap.sh
RUN ./configure --datadir=/datadir_postal
RUN make -j4
RUN make install
RUN ldconfig
WORKDIR /


# Run AWS CLI commands during the build process
RUN aws configure set aws_access_key_id $AWS_ACCESS_KEY_ID \
    && aws configure set aws_secret_access_key $AWS_SECRET_ACCESS_KEY \
    && aws s3 cp s3://datacliniq-assets/ /datacliniq-assets --recursive

RUN chmod -R 777 /datacliniq-assets

###################################################
# Install python dependencies                     #
###################################################
RUN python3 -m pip install --upgrade pip

RUN mkdir -p -m 0600 ~/.ssh && ssh-keyscan bitbucket.org >> ~/.ssh/known_hosts

COPY . .

RUN --mount=type=ssh python3 -m pip install -r requirements.txt

RUN apt-get remove -y python3-pip build-essential git apt-utils

RUN apt-get autoclean -y && apt-get autoremove -y
