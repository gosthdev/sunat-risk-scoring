alter table public.cargas drop constraint cargas_estado_check;
alter table public.cargas add constraint cargas_estado_check check (estado in (
  'firmada','error_subida','subida','encolada','intake','pendientes',
  'bronze','silver','gold','inferencia','completada','rechazada','duplicada','error'));
