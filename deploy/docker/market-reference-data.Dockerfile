FROM busybox:1.37.0@sha256:a7dbc319b1438115a207e11930dc4bb3e643dcb3ec0bdd694bb36cd8fad289ec
RUN mkdir -m 0755 /payload
COPY --chmod=0644 market_reference.json market_reference.sha256 /payload/
