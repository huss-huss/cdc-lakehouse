# Renders docs/demo.gif with https://github.com/charmbracelet/vhs (stack must be running: make demo).
# vhs docs/demo.tape
Output docs/demo.gif
Set FontSize 15
Set Width 1200
Set Height 640
Set Theme "Catppuccin Mocha"
Set TypingSpeed 25ms
Set PlaybackSpeed 3
Set Shell zsh

Hide
Type "setopt interactivecomments; export PS1='$ ' MAKEFLAGS=-s && clear" Enter
Show

Type "# silver mirrors Postgres. Order 19 is 'paid', order 71 exists:" Enter
Type `make sql Q="select id, status, amount, _is_deleted from silver_orders where id in (19, 71)"` Enter
Wait@120s /^\$$/
Sleep 2s

Type "# change the source database: ship order 19, delete order 71" Enter
Type `docker compose exec -T postgres psql -U shop -d shop -c "update orders set status='shipped', updated_at=now() where id=19" -c "delete from orders where id=71"` Enter
Wait@30s /^\$$/
Sleep 3s

Type "# Debezium -> Kafka -> bronze -> silver (MERGE, newest LSN wins)" Enter
Type "make pipeline 2>/dev/null | tail -3" Enter
Wait@180s /^\$$/
Type `make sql Q="select id, status, amount, _is_deleted from silver_orders where id in (19, 71)"` Enter
Wait@120s /^\$$/
Sleep 2s

Type "# whole lake vs Postgres" Enter
Type "make verify" Enter
Wait@120s /^\$$/
Sleep 5s
