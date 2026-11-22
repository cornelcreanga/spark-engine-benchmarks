# Wall-clock sampling only; no perf-event capabilities or privileged container needed.
# Official async-profiler v4.6 Linux amd64 archive, pinned by SHA256.
RUN curl -fLsS https://github.com/async-profiler/async-profiler/releases/download/v4.6/async-profiler-4.6-linux-x64.tar.gz -o /tmp/async-profiler.tar.gz \
 && echo '1e79ed54d8952889a2e74f993d22ee925e3322460d4f37a2ed95bfb88585da36  /tmp/async-profiler.tar.gz' | sha256sum -c - \
 && mkdir -p /opt/async-profiler \
 && tar -xzf /tmp/async-profiler.tar.gz --strip-components=1 -C /opt/async-profiler \
 && rm /tmp/async-profiler.tar.gz
