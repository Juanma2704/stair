TRUNCATE conf.child, conf.uniq, conf.items, conf.pairs, conf.scratch, conf.nokey;
INSERT INTO conf.items VALUES
 (1,'apple',1,1.5,true,'2026-01-01T00:00:00Z'),
 (2,'Apricot',NULL,2.0,false,'2025-12-31T00:00:00Z'),
 (3,'banana',3,2.5,NULL,'2026-02-01T00:00:00Z'),
 (4,'a,b',4,3.0,true,'2026-03-01T00:00:00Z'),
 (5,'c"d',NULL,3.5,false,NULL),
 (6,'x.y',6,4.0,true,'2026-04-01T00:00:00Z');
INSERT INTO conf.pairs VALUES (1,'x','p'),(1,'y','q'),(2,'x','r'),(2,'y','s');
INSERT INTO conf.scratch VALUES (1,'one'),(2,'two');
INSERT INTO conf.nokey VALUES (1,'one');
INSERT INTO conf.uniq VALUES (1,'a@x'),(2,'b@x');
INSERT INTO conf.child VALUES (1,1);
