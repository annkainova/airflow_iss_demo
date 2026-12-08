-- Таблица в БД analytics: положение МКС на момент запроса
CREATE TABLE iss_position (
  id         SERIAL PRIMARY KEY,
  ts         TIMESTAMPTZ NOT NULL,              -- момент, на который получены координаты (из API)
  latitude   NUMERIC(8,4) NOT NULL,             -- широта
  longitude  NUMERIC(9,4) NOT NULL,             -- долгота
  loaded_at  TIMESTAMPTZ NOT NULL DEFAULT now() -- когда строку записал DAG
);
