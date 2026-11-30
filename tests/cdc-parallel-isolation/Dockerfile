FROM pagila

WORKDIR /usr/src/pgcopydb
COPY ./copydb.sh ./parallel.sh ./

USER docker
CMD ["/usr/src/pgcopydb/copydb.sh"]
