# Raft 算法选主
1. 每次成为candidator的超时时间，由初始的timeout的时间和上次因为未达到quorum条件(可能是因为分票造成)新生成的随机timeout时间共同决定。
2. master 退出的原因是新的master(term更大)的发来的消息使得旧master 退出成为follower;
3. 每次成为candidator进行新一轮选举会使得term + 1;

   ![raft 选主](http://oss-comments.youku.com/pic/ruPO1xRv/1506091391930.png)
