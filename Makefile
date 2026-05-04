all:
	g++ np_single_proc.cpp -o np_single_proc -O3 -Wall
	g++ np_multi_proc.cpp -o np_multi_proc -O3 -Wall
clean:
	rm -f np_single_proc np_multi_proc