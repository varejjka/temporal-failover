FROM python:3.15-slim-trixie
    
WORKDIR /app
COPY src/ .
RUN pip install --upgrade pip
#RUN pip install -r requirements.txt

CMD [ "python3", "./main.py" ]