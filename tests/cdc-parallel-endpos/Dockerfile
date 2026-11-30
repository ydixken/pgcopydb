FROM pagila

WORKDIR /usr/src/pgcopydb
COPY ./copydb.sh ./attach-kill.gdb ./

USER docker
CMD ["bash", "/usr/src/pgcopydb/copydb.sh"]
