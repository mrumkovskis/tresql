      -- HSQL DB CREATE SCRIPT --

CREATE TABLE contact (
    id integer NOT NULL,
    name varchar(50),
    sex varchar(1),
    birth_date date,
    email varchar(50)
)
//
CREATE TABLE notes (
  id integer NOT NULL,
  contact_id integer NOT NULL,
  note_date timestamp,
  note varchar(250)
)
//
CREATE TABLE visit (
  id integer NOT NULL,
  contact_id integer NOT NULL,
  visit_date date NOT NULL,
  visit_time time NOT NULL,
)
//
CREATE TABLE event (
  id integer NOT NULL,
  event_instant timestamp with time zone,
  event_time time(3) with time zone
)
//
INSERT INTO event VALUES (1, TIMESTAMP '2024-03-15 10:15:30+02:00', TIME '10:15:30+02:00')
//
INSERT INTO event VALUES (2, TIMESTAMP '2024-03-15 23:59:59.123+00:00', TIME '23:59:59.123+00:00')
//
INSERT INTO event VALUES (3, null, null)
//
alter table contact add primary key (id)
//
alter table notes add primary key (id)
//
alter table notes add foreign key (contact_id) references contact(id)
//
alter table visit add primary key (id)
//
alter table visit add foreign key (contact_id) references contact(id)
//
CREATE SEQUENCE seq1 START WITH 100000
