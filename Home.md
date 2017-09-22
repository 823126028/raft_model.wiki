# Raft 算法选主
1. 每次成为candidator的超时时间，由初始的timeout的时间和上次因为未达到quorum条件(可能是因为分票造成)新生成的随机timeout时间共同决定。
2. master 退出的原因是新的master(term更大)的发来的消息使得旧master 退出成为follower;
3. 每次成为candidator进行新一轮选举会使得term + 1;
4.  如果一个服务器的currentTerm小于另外一个服务器,那么他将更新currentTerm到更大的值。

5.  如果一个Candidate或者Leader发现自己的Term已经过时,会立即转换角色为Follower 状态。

6.  如果一个服务器收到一个过时Term的请求,将会拒绝回答。

![raft 选主](http://oss-comments.youku.com/pic/ruPO1xRv/1506091391930.png)


``` java

package raft;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import raft.result.VoteResult;

public class Paticipator {
	private int index;
	private int state;
	private int curTerm;
	private int masterIndex;
	private Map<Integer,Integer> voteBox;
	private Set<Integer> supportors;
	private long candidateTimeOut;
	private int heatBeatTimeOut;
	private long lastTickTime;
	private long electionTimeOut;
	private boolean isShutUp;

	
	public int getIndex() {
		return index;
	}

	public void setIndex(int index) {
		this.index = index;
	}

	public int getCurTerm() {
		return curTerm;
	}

	public void setCurTerm(int curTerm) {
		this.curTerm = curTerm;
	}

	public boolean isShutUp() {
		return isShutUp;
	}

	public void setShutUp(boolean isShutUp) {
		this.isShutUp = isShutUp;
	}

	public Paticipator(int index, int heatBeatTimeOut){
		this.index = index;
		this.curTerm = 0;
		this.masterIndex = -1;
		lastTickTime = System.currentTimeMillis();
		this.heatBeatTimeOut = heatBeatTimeOut;
		this.isShutUp = false;
		this.voteBox = new HashMap<Integer,Integer>();

		resetNormalStatus(heatBeatTimeOut);
	}
	
	private void resetNormalStatus(long electionTimeOutLast){
		this.state = 0;
		electionTimeOut = System.currentTimeMillis() + electionTimeOutLast;
	}
	
	private boolean tickTimeOut(){
		return System.currentTimeMillis() - lastTickTime  > this.heatBeatTimeOut;
	}
	
	private boolean electionTimeOut(){
		return System.currentTimeMillis() > electionTimeOut;
	}
	
	public void start(){
		Log.log(this, "start");
		while(true){
			if(isShutUp){
				try {
					Thread.sleep(30);
				} catch (InterruptedException e) {
					// TODO Auto-generated catch block
					e.printStackTrace();
				}
				continue;
			}
			if(state == 0){
				if(electionTimeOut() && tickTimeOut()){
					Log.log(this, "election time out:" + (System.currentTimeMillis() - electionTimeOut));
					Log.log(this, "tick time out:" + ( System.currentTimeMillis() - lastTickTime  - this.heatBeatTimeOut));

					Log.log(this, "beginOneRoundVote");
					beginOneRoundVote();
				}
			}else if (state == 1){
				if(!isCandidateTimeOut()){
					if (checkQuorum()) {
						masterIndex = this.index;
						state = 2;
						Log.log(this, "be master");
						continue;
					}
				}else{
					resetNormalStatus(new Random().nextInt(150) + 150);
				}
			}else if(state == 2){
				Log.log(this, "begin to send info");
				sendAllInfo();
				try {
					Thread.sleep(this.heatBeatTimeOut / 3);
				} catch (InterruptedException e) {
					e.printStackTrace();
				}
			}
			try {
				Thread.sleep(this.heatBeatTimeOut / 2);
			} catch (InterruptedException e) {
				e.printStackTrace();
			}
		}
	
	}
	
	private boolean checkQuorum(){
		Log.log(this, "supporters:" + supportors.size() );
		return supportors.size() > PaticipatorManager.getInstance().getAllPaticipator().size() /2 ;
	}
	
	public void beginOneRoundVote(){
		state = 1;
		this.curTerm++;
		this.candidateTimeOut = System.currentTimeMillis() + 100;
		supportors = new HashSet<Integer>();
		askAllVotes();
	}
	
	private boolean isSelf(Paticipator paticipator){
		return paticipator.index == this.index;
	}
	
	private void sendAllInfo(){
		for (Paticipator paticipator : PaticipatorManager.getInstance().getAllPaticipator()) {
			if(isSelf(paticipator)){
				continue;
			}
			sendInfo(paticipator);
		}
	}
	
	private boolean isCandidateTimeOut(){
		return System.currentTimeMillis() > this.candidateTimeOut;
	}
	
	public void askAllVotes(){
		for (Paticipator paticipator : PaticipatorManager.getInstance().getAllPaticipator()) {
			askVote(paticipator);
		}
	}
	
	public boolean askVote(Paticipator paticipator){
		
		VoteResult voteResult = paticipator.acVote(this);
		//应答投票会交换term,一旦发现term过时，变成follower, change term
		if(voteResult.isSuccess()){
			supportors.add(paticipator.index);
			return true;
		}
		if(voteResult.getNowTerm() > curTerm){
			this.state = 0;
			this.curTerm = voteResult.getNowTerm();
			return false;
		}
		return true;
	}
	
	public VoteResult acVote(Paticipator paticipator){
		if(isShutUp){
			return new VoteResult(false, 0);
		}
		if(paticipator.curTerm < curTerm){
			return new VoteResult(false, curTerm);
		}
		synchronized (this) {
			if(voteBox.get(paticipator.curTerm) != null){
				return new VoteResult(false, curTerm);
			}
			voteBox.put(paticipator.curTerm, paticipator.index);
			return new VoteResult(true, curTerm);
		}
	}
	
	public void sendInfo(Paticipator paticipator){
		paticipator.acInfo(this);
	}
	
	public AskResult acInfo(Paticipator paticipator){
		if(isShutUp){
			return new AskResult(false, 0);
		}
		if(paticipator.curTerm < curTerm){
			return new AskResult(false, curTerm);
		}
		if(paticipator.curTerm > curTerm){
			if(state == 2){
				Log.log(this, "be follower");
				state = 0;
			}
		}
		//收到master 请求,一旦发现term过时，变成follower, change term
		this.masterIndex = paticipator.masterIndex;
		this.curTerm = paticipator.curTerm;
		this.lastTickTime = System.currentTimeMillis();
		return new AskResult(true, curTerm);
	}

}

```