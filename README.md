# demo-kafka-service
Sebelum nya saya mau ucapkan terakasih sudah memberikan saya assassment dengan menggunakan quarkus ini ,
buat saya jadi beneran terjun di quarkus dan ternyata seru juga , semoga bisa berkelanjutan

pertama saya mau jabarin untuk assassment point 1
Soal 1:
Bangun layanan yang menerima data dari Kafka topic, melakukan manipulasi data, 
dan menulisnya kembali ke Kafka atau menyimpannya ke database.
Menggunakan tech stack:
Programming Language: Java 17;
Framework: Quarkus Version 3.31.3;
Dataset: Dataset menggunakan Custom Transactional Data (JSON) yang mensimulasikan data pembelian produk layanan pulsa;
Database: mysql;

Flow di point 1
TransactionListener (Incoming): Aplikasi ngelisten dari Kafka topic bss-orders.
TransacationService : 
-Menggunakan JsonPath untuk memetakan payload JSON mentah menjadi object Java secara dinamis 
 berdasarkan konfigurasi di application.properties
-memanipulasi struktur data dari mentah ke Map terstruktur
-manipulasi perkalian antara harga dan qty
-manipulasi kategori berdasarkan nilai total
-save ke db transaction
-mengirimkan hasil data yg di manipulasi ke topic 'process-orders' pake emitter

step by step nya 
saya baca baca dulu referensi dulu di https://quarkus.io/guides/
setelah itu bikin project nya https://code.quarkus.io/
setelah itu saya cari depedency yg sesuai dengan kebutuhan assassment nya dan dengan tech yg saya gunakan
setelah maven build saya jalankan perintah mvn clean compile -U untuk mengunduh seluruh library yang dibutuhkan
setelah itu baru saya bikin struktur entity, listener, service
setelah itu saya lanjut ngerjain config an di application-properties perihal settup db , kafka, sama mapping path nya
setelah itu saya buat docker-compose.yml fungsi nya untuk nyediain Kafka dan MySQL (namun disini karna mysql saya udah ada jadi saya gk gunakan saya komen)
setelah itu saya jalan kan di root folder perintah `docker-compose up -d` untuk create si kafka dan mysql nya

setelah config an saya rasa sudah semua baru sama mulai melakukan kodingan dengen referensi dari https://quarkus.io/guides/
setelah selesai saya running menggunakan ./mvnw quarkus:dev, di awal running saya menemukan error 
- invalid topics: [xl/demo/order/v1/collect-data]
  penyebabnya : ini karena nama topic yang saya pasang di application.properties mengandung garis miring
                di kaafka membolehkan, saya telusuri kadang Quarkus/SmallRye nganggap itu sebagai nama yang mencurigakan
                kalau topicnya belum dibikin manual di broker Kafkanya
  solusinya : bikin topik manual di kafka nya dengan perintah di docker `docker exec -it kafka_ifglife kafka-topics --create --topic bss-orders --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1`
              sama update nama topic nya jadi bss-orders, begitupun juga dengan yang process-out bikin manual juga `docker exec -it kafka_ifglife kafka-topics --create --topic processed-orders --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1` 
              dan update di properties nya jadi process-orders
setelah running saya jalan kan perintah trigger incoming "docker exec -it kafka_ifglife kafka-console-producer --broker-list localhost:9092 --topic bss-orders"
setelah muncul tanda > saya kirim kan data JSON sebagai body incoming nya `{"msgData": {"product_name": "XL_HOME_ULTRA", "msisdn": "087813002065", "price": 12000000, "quantity": 1, "status": "SUCCESS"}}`
- Error Blocking Operation -> Sempat muncul error karena urusan database (blocking) jalan di thread Kafka (reactive).
  Solusinya -> Saya tambah anotasi @Blocking supaya prosesnya aman.
- setelah saya test ternyata mendaptkan error InvalidPathException saya lakuin pengecekan dulu di application properties saya yg mapping.path.data, setelah saya checck ternyata saya salah dalam buat jsonPath nya
  solusi nya -> saya update mapping.path.data di application propertiesnya dan enhance sedikit di transaction service nya untuk mapping jsonPathnya dan saya running ulang dan test ulang dan berhasil
berhasil listen dari kafka, manipulasi data, save db dan mengirimkan kembali ke Kafka

Mohon maaf jika ada yang kurang dalam assasssment di soal pertama nya , 


soal 2 :
Buatkan BPMN untuk proses checkout di marketplace, termasuk penjelasan mengenai service yang digunakan serta ilustrasi BPMN-nya dalam test code tersebut. Mohon agar prosesnya dibuat menggunakan Kogito.
saya menggunakan kogito untuk mengorkestrasi proses checkout. Seperti yang terlihat pada file checkout.bpmn:
Start Checkout -> menerima input data transaksi.
Process Logic Service -> sebuah Service Task yang secara otomatis memanggil fungsi handleCheckout di layer service java. Ini memisahkan antara alur bisnis (workflow) dan implementasi teknis (code).
End Checkout -> Proses berakhir setelah data berhasil dimanipulasi dan disimpan ke database.

- termasuk penjelasan mengenai service yang digunakan serta ilustrasi BPMN-nya dalam test code tersebut
service yang digunakan adalah TransactionService, spesifiknya method handleCheckout. 
service ini bertugas menerima payload mentah, melakukan transformasi data menggunakan JsonPath, 
menghitung total harga, menentukan kategori (PRIORITAS/REGULAR), dan melakukan persistensi data ke database MySQL menggunakan Hibernate Panache.

pengetesan nya
Skenario test
Karena sistem ini pake event-driven (tidak melalui HTTP), pengetesan dilakukan dengan mensimulasikan event dari Kafka producer
1. Trigger Event -> Saya mengirimkan data JSON melalui terminal Docker Kafka ke topic bss-orders
   `docker exec -it kafka_ifglife kafka-console-producer --broker-list localhost:9092 --topic bss-orders`
   dengan payload :
   `{"msgData": {"product_name": "XL_HOME_ULTRA", "msisdn": "087813002065", "price": 12000000, "quantity": 1, "status": "SUCCESS"}}`
2. BPMN Orchestration -> kogito secara otomatis menangkap pesan tersebut, memulai instance proses checkout, dan meneruskannya ke TransactionService.handleCheckout
3. Verifikasi Database -> saya melakukan pengecekan langsung ke mysql untuk memastikan data berhasil dimanipulasi (perhitungan total & kategori) dan disimpan
    dengan query `SELECT * FROM transaction WHERE msisdn = '087813002065';`
4. Verifikasi Outgoing Event-> memastikan hasil olahan dikirim kembali oleh Emitter ke topic processed-orders 
   `docker exec -it kafka_ifglife kafka-console-consumer --bootstrap-server localhost:9092 --topic processed-orders --from-beginning`
5. Test Code -> untuk memastikan alur BPMN berjalan sesuai rencana, saya menyediakan integration test pake fitur native dari Quarkus dan Kogito.
    - File Test: CheckoutProcessTest.java
    - Tujuan -> memvalidasi kalo service task di dalam BPMN berhasil terhubung dengan TransactionService dan menyelesaikan siklus checkout hingga tuntas.
    - Cara Kerja Test -> Dependency Injection: menggunakan @Inject Process<CheckoutRequest> untuk memuat definisi proses BPMN yang telah dibuat.
       Mocking Payload -> Membuat object CheckoutRequest dengan data JSON simulasi sebagai input.
       Execution -> Menjalankan instance proses secara programatik melalui checkout_process.createInstance(request).start().
       Assertion -> Memverifikasi status akhir proses. Jika status menunjukkan STATE_COMPLETED, maka dipastikan flow dari Start Event ke Service Task (logic bisnis & database) hingga End Event telah sukses dieksekusi tanpa error.
   untuk test nya bisa menggunakan `./mvnw test -Dtest=CheckoutProcessTest`

untuk soal no 2 sebelum nya saya belum tau tentang BPMN maupun kogito 
di nomor 2 ini saya sedikit mengandalkan AI dalam pembuatan nya namun dengan sembari belajar untuk mengatahui lebih dalam perihal BPMN dan Kogito
setelah mengerjakan nya saya jadi mengerti fungsi BPMN dan kogito itu untuk pemisah alur bisnis dari code, visualisasi proses , otomatisasi orkestra, 
dan aligilitas pengembangan , apapun hasil ny saya sangat berterimakasih sudah dikasih assassment tersebut 
Mohon maaf jika ada yg tidak sesuai dengan assassment nya , terimakasih
