Nama : Fanky Wellsy Pongoh
NIM : 11221021

**Ringkasan**

Sistem Pub-Sub Log Aggregator ini dibangun sebagai sistem terdistribusi menggunakan Docker Compose dan terdiri dari empat komponen utama, yaitu Publisher sebagai pembuat simulasi event, Aggregator yang berperan sebagai consumer idempoten berbasis FastAPI, Broker menggunakan Redis sebagai antrean pesan, serta Storage berupa PostgreSQL untuk menyimpan data secara permanen. Arsitektur sistem menerapkan pola publish–subscribe dengan mekanisme at-least-once delivery, namun risiko pemrosesan ganda diatasi melalui proses deduplikasi menggunakan unique constraint pada tabel processed_events, sehingga perilaku sistem mendekati exactly-once. Setiap event diproses dalam satu transaksi atomik dengan isolation level READ COMMITTED, yang memungkinkan sistem tetap konsisten dan terhindar dari race condition meskipun dijalankan oleh banyak worker secara bersamaan. Dari hasil pengujian, sistem mampu menangani lebih dari 20.000 event dengan tingkat duplikasi sekitar 35% dalam waktu kurang dari 2 detik. Untuk menjaga idempotensi dan konsistensi data, sistem memanfaatkan perintah INSERT ... ON CONFLICT DO NOTHING serta pembaruan counter secara atomik menggunakan UPDATE SET count = count + 1, sehingga tidak terjadi kehilangan data akibat konflik update. Selain itu, data tetap aman meskipun container di-restart karena disimpan menggunakan Docker named volumes, dan akses jaringan dijaga melalui isolated bridge network agar database tidak terekspos ke jaringan publik.

***Keputusan Desain**

Dalam idempotency sistem terdistribusi dengan at-least-once delivery, pesan yang sama dapat dikirim berkali-kali akibat kegagalan acknowledgment atau retry otomatis. Maka dari itu implementasi Idempotent Consumer menggunakan unique constraint database.

Dalam Deduplication Store, sistem terdistribusi berpotensi memproses event yang sama lebih dari satu kali akibat retry, redelivery, atau kegagalan jaringan. Untuk memastikan setiap event hanya diproses sekali secara persisten dan efisien, diterapkan dua-layer deduplication storage di PostgreSQL yang menyimpan riwayat event dan melakukan validasi sebelum pemrosesan lanjutan.

Dalam pengelolaan transaksi dan konkurensi, kondisi race dapat terjadi ketika beberapa worker memproses event yang sama secara bersamaan. Untuk mencegah inkonsistensi data, sistem menggunakan PostgreSQL transaction dengan isolation level READ COMMITTED serta atomic counter updates sehingga setiap perubahan data terjadi secara aman dan terkoordinasi.

Dalam ordering pesan pada sistem terdistribusi, tidak tersedianya global clock menyulitkan penentuan urutan pesan secara absolut. Oleh karena itu digunakan source-based ordering yang memanfaatkan timestamp dan partial ordering, sehingga urutan pesan tetap konsisten dalam konteks sumber event masing-masing.

Dalam retry dan error handling, kegagalan sementara (transient failures) seperti timeout atau gangguan jaringan dapat menyebabkan proses terhenti atau data hilang. Untuk mengatasinya, sistem menerapkan multi-layer retry mechanism dengan backoff strategy, sehingga kegagalan dapat ditangani secara bertahap tanpa mengorbankan keandalan data.

**Hasil Uji Performa**

Pengujian performa dilakukan menggunakan lebih dari 20.000 event dengan tingkat duplikasi mencapai 35% untuk mensimulasikan kondisi redelivery pada sistem terdistribusi. Sistem dijalankan dengan 10 worker secara konkuren sebagai stress test, serta variasi batch size mulai dari 10 hingga 500 untuk mengevaluasi pengaruh batching terhadap throughput dan stabilitas pemrosesan.

Pada pengujian konkurensi, beberapa worker secara simultan mencoba memproses event yang sama. Hasil menunjukkan hanya satu worker yang berhasil memproses event, sementara sisanya terdeteksi sebagai duplikat, menandakan unique constraint bekerja efektif tanpa race condition. Selain itu, uji atomic increment membuktikan bahwa seluruh pembaruan data tercatat dengan akurat tanpa adanya lost update meskipun dijalankan oleh puluhan worker secara bersamaan.

Uji stress dengan 20.000 event dan 35% data duplikat menunjukkan sistem mampu memproses sekitar 13.000 event unik dan membuang sekitar 7.000 event duplikat secara konsisten. Proses ini diselesaikan dalam waktu kurang dari 2 detik dengan throughput lebih dari 10.000 event per detik pada pengujian in-memory, yang menandakan sistem memiliki kinerja tinggi pada beban besar.

Pengujian batch processing dengan berbagai ukuran batch menunjukkan throughput yang relatif stabil di semua konfigurasi, yaitu sekitar 100.000 event per detik. Hal ini mengindikasikan bahwa variasi batch size tidak memberikan pengaruh signifikan terhadap performa dalam skenario pengujian in-memory, sehingga pemilihan batch size dapat disesuaikan dengan kebutuhan operasional tanpa risiko penurunan kinerja.

Evaluasi efisiensi memori menunjukkan bahwa struktur deduplication set mampu menyimpan hingga 20.000 entri dengan penggunaan memori kurang dari 1 MB, jauh di bawah batas 10 MB yang ditetapkan. Hasil ini menegaskan bahwa mekanisme deduplikasi yang digunakan tidak hanya cepat, tetapi juga hemat memori dan aman untuk digunakan pada skala besar.

**Teori**

Sistem terdistribusi dicirikan oleh concurrency, lack of a global clock, dan independent failure. Dalam konteks Pub-Sub Aggregator, tantangan utamanya adalah mencapai transparansi lokasi dan skalabilitas. Trade-off utama dalam desain ini adalah antara latensi dan konsistensi. Penggunaan asinkronitas pada Pub-Sub meningkatkan throughput karena publisher tidak menunggu consumer, namun ini mengorbankan kepastian waktu pengiriman (Kleppmann, 2017). Selain itu, terdapat trade-off antara pemisahan komponen (decoupling) dan kompleksitas pemantauan (observability); semakin terpisah sistemnya, semakin sulit melacak aliran pesan secara end-to-end.

Arsitektur publish-subscribe dipilih ketika sistem membutuhkan loose coupling secara spasial dan temporal. Secara teknis, ini lebih unggul daripada client-server tradisional (request-response) saat menangani skenario satu-ke-banyak (fan-out). Alasan teknis utamanya adalah eliminasi ketergantungan langsung: publisher tidak perlu mengetahui identitas atau jumlah consumer. Ini memungkinkan sistem untuk menangani beban puncak (load spikes) dengan lebih baik melalui antrean pesan, berbeda dengan client-server yang berisiko mengalami kegagalan berantai (cascading failure) jika server tujuan kelebihan beban (Coulouris et al., 2011).

At-least-once delivery menjamin pesan sampai minimal satu kali, namun berisiko duplikasi jika acknowledgment gagal. Sebaliknya, exactly-once adalah kondisi ideal yang sulit dicapai tanpa biaya performa tinggi. Solusi praktisnya adalah menggunakan idempotent consumer (Kleppmann, 2017). Di sini, aggregator dirancang agar memproses pesan yang sama berulang kali tidak mengubah status sistem setelah proses pertama. Peran idempotency adalah mengubah semantik pengiriman "paling tidak sekali" menjadi "seolah-olah tepat sekali" di sisi aplikasi.

Untuk mencegah tabrakan data (collision) dan mendukung deduplikasi, skema penamaan topic harus hierarkis (misal: service.v1.event_type). Untuk event_id, penggunaan UUID v4 atau ULID sangat disarankan karena sifatnya yang collision-resistant tanpa memerlukan koordinasi pusat. Dalam rancangan, setiap event menyertakan source_id dan sequence_number yang digabungkan menjadi hash unik. Ini memastikan bahwa meskipun pesan dikirim ulang oleh publisher, aggregator dapat mengenalinya sebagai entitas yang sama melalui durable dedup store (Coulouris et al., 2011).

Pengurutan pesan secara total sulit dilakukan dalam sistem terdistribusi tanpa bottleneck terpusat. Pendekatan praktis menggunakan timestamp dari sumber yang digabung dengan monotonic counter (misal: Lamport Clock). Batasannya adalah clock drift antar server yang dapat menyebabkan pesan yang secara logis terjadi lebih dulu memiliki timestamp lebih lambat. Dampaknya, aggregator mungkin memproses data dalam urutan yang salah kecuali menggunakan mekanisme buffering atau sequence validation (Kleppmann, 2017).

Kegagalan dapat berupa network partition, node crash, atau poison pill messages. Mitigasi yang digunakan meliputi exponential backoff pada retry untuk menghindari thundering herd, dan penggunaan dead-letter queues (DLQ) untuk menyimpan pesan yang gagal diproses permanen. Untuk pemulihan pasca-crash, aggregator harus menyimpan offset terakhir yang berhasil diproses ke dalam durable storage sehingga dapat melanjutkan tugasnya tanpa kehilangan data (Coulouris et al., 2011).

Aggregator sering kali mengadopsi eventual consistency, di mana status total mungkin tidak akurat seketika namun akan konvergen seiring waktu. Peran idempotency dan deduplikasi di sini sangat krusial; keduanya memastikan bahwa ketika semua pesan dalam antrean telah diproses, hasil akhirnya akan sama terlepas dari berapa kali pesan tersebut diterima atau urutan kedatangannya yang sedikit bergeser (Kleppmann, 2017).

ACID & Isolation Level: Dalam rancangan aggregator, setiap pembaruan status (misalnya total akumulasi nilai) harus bersifat Atomic menggunakan tingkat isolasi Read Committed untuk menghindari dirty reads. Strategi Menghindari Lost-Update: Masalah lost-update terjadi jika dua consumer membaca nilai 10, keduanya menambah 5, dan menulis kembali 15 (seharusnya 20).

Locking & Idempotent Write menggunakan Optimistic Concurrency Control (OCC).

Menggunakan Docker Compose untuk mendefinisikan seluruh stack (Broker, Aggregator, DB). Keamanan jaringan lokal dikelola melalui isolated bridge networks sehingga DB tidak terekspos ke luar. Persistensi data dijamin melalui named volumes untuk menghindari kehilangan data saat kontainer dimulai ulang. Terakhir, observability diimplementasikan dengan mengekspos metrik (seperti message lag dan error rate) ke Prometheus yang divisualisasikan melalui Grafana (Coulouris et al., 2011).


**Daftar Pustaka**

Coulouris, G., Dollimore, J., Kindberg, T., & Blair, G. (2011). Distributed systems: Concepts and design (Edisi ke-5). Addison-Wesley.

Kleppmann, M. (2017). Designing data-intensive applications: The big ideas behind reliable, scalable, and maintainable systems. O'Reilly Media.