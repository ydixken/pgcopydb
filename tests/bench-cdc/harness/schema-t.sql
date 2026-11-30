create table public.t_barrier(id bigserial primary key);
create function public.bench_barrier() returns trigger
  language plpgsql as $$begin return new; end;$$;
create trigger bench_always before insert on public.t_barrier
  for each row execute function public.bench_barrier();
alter table public.t_barrier enable always trigger bench_always;
