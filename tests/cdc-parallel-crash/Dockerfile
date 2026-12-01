FROM pagila

WORKDIR /usr/src/pgcopydb
COPY ./parallel.sh ./copydb.sh ./recovery-rows.sh ./facts-recovery.sh ./kill-at.gdb ./step-sync.gdb ./

USER docker
CMD ["bash", "/usr/src/pgcopydb/copydb.sh"]
