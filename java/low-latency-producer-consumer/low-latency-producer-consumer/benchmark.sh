java -jar target/benchmarks.jar -f 1 -wi 3 -i 5

# Optional: isolate cores 0 and 1 to minimize Jitter
#docker build -t queue-bench -f docker/Dockerfile .
#docker run --rm -it --cpuset-cpus="0,1" queue-bench