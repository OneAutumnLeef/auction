# Auction war room

Live bidding assistant for a ten-team IPL-style fantasy auction. Served at https://derajyojith.dev/auction/

Everyone who opens the page shares one live board: each sale logged on any device shows up on the others within a second or two. Sync runs over the public HiveMQ MQTT broker with retained messages, and every device also keeps its own copy in the browser. The board is locked with a team password: the board's address is derived from the password, so it appears nowhere in this code. Each device asks once and remembers. After unlocking, add `?room=name` to the URL for a separate practice board.
