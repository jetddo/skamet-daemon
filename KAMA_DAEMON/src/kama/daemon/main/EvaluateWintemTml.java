package kama.daemon.main;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.text.SimpleDateFormat;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import org.apache.commons.configuration2.Configuration;
import org.apache.commons.configuration2.builder.fluent.Configurations;

import kama.daemon.common.db.DatabaseManager;
import kama.daemon.common.util.DaemonSettings;
import kama.daemon.common.util.DaemonUtils;

/**
 * WINTEM 적시성 평가 프로그램
 */
public class EvaluateWintemTml {

	private SimpleDateFormat logDateFormat = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS");
	
	//private final String wintemRootPath = "//172.26.56.124/data_store/KIM_RDPS_WINTEM";
	private final String wintemRootPath = "/data/DATA_STORE/KIM_RDPS_WINTEM";

	private final String wintemModel = "KIM RDPS";
	private final String wintemDomain = "NORMAL";

	// 평가 대상 기간
	private final int evaluationDays = 2;

	// 모델 발표시각 (UTC)
	private final int[] issueHours = {0, 6, 12, 18};

	// 생산 완료 허용시간
	private final int evaluationDelayHours = 6;

	// 생산 개수 기준
	private final int expectedFileCount = 407;
	private final int normalFileCount = 400;

	// 평가 대상 고도 및 예측시간
	private final String heightPattern = "010|020|025|030|040|050|060|070|080|090|100";
	private final String fcstHourPattern = "[0-2][0-9]|3[0-6]";

	private final DateTimeFormatter directoryFormatter = DateTimeFormatter.ofPattern("yyyy/MM/dd/HH");
	private final DateTimeFormatter timeFormatter = DateTimeFormatter.ofPattern("yyyyMMddHHmm");
	private final DateTimeFormatter secondFormatter = DateTimeFormatter.ofPattern("yyyyMMddHHmmss");

	private final String mergeEvaluationResultQuery =

			" MERGE INTO AAMI.EVAL_WINTEM_TML_RESULT A					"+
			" USING (													"+
			"	SELECT TO_DATE(?, 'YYYYMMDDHH24MI') AS ISSUED_TM,				"+
			"		   ? AS MODEL,								"+
			"		   ? AS DOMAIN,								"+
			"		   ? AS COUNT,								"+
			"		   TO_DATE(?, 'YYYYMMDDHH24MISS') AS FIRST_TM,	"+
			"		   TO_DATE(?, 'YYYYMMDDHH24MISS') AS LAST_TM,	"+
			"		   ? AS SCORE,										"+
			"		   ? AS EVAL_MESSAGE								"+
			"	FROM DUAL												"+
			" ) B														"+
			" ON (														"+
			"	A.ISSUED_TM = B.ISSUED_TM												"+
			"	AND A.MODEL = B.MODEL						"+
			"	AND A.DOMAIN = B.DOMAIN					"+
			" )															"+
			" WHEN MATCHED THEN UPDATE SET								"+
			"	A.COUNT = B.COUNT,						"+
			"	A.FIRST_TM = B.FIRST_TM,					"+
			"	A.LAST_TM = B.LAST_TM,						"+
			"	A.SCORE = B.SCORE,										"+
			"	A.EVAL_MESSAGE = B.EVAL_MESSAGE							"+
			" WHEN NOT MATCHED THEN INSERT (							"+
			"	ISSUED_TM, MODEL, DOMAIN,						"+
			"	COUNT, FIRST_TM, LAST_TM,			"+
			"	SCORE, EVAL_MESSAGE										"+
			" ) VALUES (												"+
			"	B.ISSUED_TM, B.MODEL, B.DOMAIN,					"+
			"	B.COUNT, B.FIRST_TM, B.LAST_TM,		"+
			"	B.SCORE, B.EVAL_MESSAGE									"+
			" )															";

	private Configuration config;

	private DatabaseManager dbManager;

	public boolean initialize() {

		Configurations configs = new Configurations();

		try {

			this.config = configs.properties(new File(DaemonUtils.getConfigFilePath()));

			this.dbManager = DatabaseManager.getInstance();
			this.dbManager.setConfig(new DaemonSettings(this.config));
			this.dbManager.setAutoCommit(false);

			return true;

		} catch (Exception e) {

			System.out.println("Error : EvaluateWintem.initialize -> " + e);
			e.printStackTrace();

			this.destroy();

			return false;
		}
	}

	public void destroy() {

		if(this.dbManager != null) {
			this.dbManager.safeClose();
		}
	}

	private void process() {

		System.out.println(this.logDateFormat.format(new Date()) + " -> ::::: Start EvaluateWintem :::::");

		try {

			this.evaluateWintem();

		} catch (Exception e) {

			System.out.println("Error : EvaluateWintem.process -> " + e);
			e.printStackTrace();
		}

		System.out.println(this.logDateFormat.format(new Date()) + " -> ::::: End EvaluateWintem :::::");
	}

	/**
	 * WINTEM 적시성 평가
	 */
	private void evaluateWintem() {

		List<Map<String, Object>> evaluationResultList = new ArrayList<Map<String, Object>>();

		long startMillis = System.currentTimeMillis();

		int normalCount = 0;
		int delayCount = 0;
		int incompleteCount = 0;
		int missingCount = 0;
		int errorCount = 0;

		double totalScore = 0d;

		try {

			Instant now = Instant.now();

			// UTC 기준 현재 날짜 및 평가 대상 기간 설정
			LocalDate today = now.atOffset(ZoneOffset.UTC).toLocalDate();
			LocalDate startDate = today.minusDays(this.evaluationDays);
			LocalDate endDate = today.plusDays(1);

			// WINTEM 저장 디렉토리 확인
			File rootDirectory = new File(this.wintemRootPath);

			if(!rootDirectory.isDirectory() || !rootDirectory.canRead()) {
				throw new IOException("WINTEM root directory is not accessible : " + this.wintemRootPath);
			}

			System.out.println("Target Root : " + this.wintemRootPath);
			System.out.println("Evaluation Period (UTC) : " + startDate + " ~ " + today);

			for(LocalDate date = startDate ; date.isBefore(endDate) ; date = date.plusDays(1)) {

				for(int issueHour : this.issueHours) {

					LocalDateTime issueTime = date.atTime(issueHour, 0);
					LocalDateTime deadlineTime = issueTime.plusHours(this.evaluationDelayHours);

					Instant deadlineInstant = deadlineTime.toInstant(ZoneOffset.UTC);

					// 생산 완료 기준시각이 도래하지 않은 자료는 평가 대상에서 제외
					if(deadlineInstant.isAfter(now)) {
						continue;
					}

					String directoryPath = this.wintemRootPath + File.separator + issueTime.format(this.directoryFormatter);

					File directory = new File(directoryPath);

					Map<String, Object> result = null;

					try {

						result = this.evaluateWintemDirectory(directory, issueTime, deadlineInstant);

					} catch (Exception e) {

						System.out.println("Error : Evaluate Directory -> " + directoryPath);
						e.printStackTrace();

						errorCount++;

						continue;
					}

					evaluationResultList.add(result);

					String evalMessage = String.valueOf(result.get("evalMessage"));

					if("NORMAL".equals(evalMessage)) {

						normalCount++;

					} else if("DELAY".equals(evalMessage)) {

						delayCount++;

					} else if("INCOMPLETE".equals(evalMessage)) {

						incompleteCount++;

					} else if("MISSING".equals(evalMessage)) {

						missingCount++;
					}

					totalScore += ((Number)result.get("score")).doubleValue();

					this.printEvaluationResult(result);
				}
			}

			this.insertEvaluationResultList(evaluationResultList);

			this.dbManager.commit();

			int totalCount = evaluationResultList.size();

			double averageScore = totalCount > 0 ? totalScore / totalCount : 0d;
			double normalRate = totalCount > 0 ? normalCount * 100d / totalCount : 0d;

			long elapsedMillis = System.currentTimeMillis() - startMillis;

			System.out.println("============================================================");
			System.out.println(" WINTEM Timeliness Evaluation Result");
			System.out.println("------------------------------------------------------------");
			System.out.println(" Period (UTC)    : " + startDate + " ~ " + today);
			System.out.println(" Model           : " + this.wintemModel);
			System.out.println(" Domain          : " + this.wintemDomain);
			System.out.println(" Expected Files  : " + this.expectedFileCount);
			System.out.println(" Normal Criteria : " + this.normalFileCount);
			System.out.println(" Allowed Hours   : " + this.evaluationDelayHours);
			System.out.println("------------------------------------------------------------");
			System.out.println(" Total           : " + totalCount);
			System.out.println(" NORMAL          : " + normalCount);
			System.out.println(" DELAY           : " + delayCount);
			System.out.println(" INCOMPLETE      : " + incompleteCount);
			System.out.println(" MISSING         : " + missingCount);
			System.out.println(" ERROR           : " + errorCount);
			System.out.println(" Normal Rate     : " + String.format("%.2f", normalRate) + "%");
			System.out.println(" Average Score   : " + String.format("%.2f", averageScore));
			System.out.println("------------------------------------------------------------");
			System.out.println(" Elapsed Time    : " + elapsedMillis + " ms");
			System.out.println("============================================================");

		} catch (Exception e) {

			e.printStackTrace();

			this.dbManager.rollback();

			throw new RuntimeException("EvaluateWintem.evaluateWintem failed.", e);
		}
	}

	/**
	 * 발표시각별 WINTEM 생산 디렉토리 평가
	 */
	private Map<String, Object> evaluateWintemDirectory(File directory, LocalDateTime issueTime, Instant deadlineInstant) throws Exception {

		Map<String, Object> result = new HashMap<String, Object>();

		result.put("issuedTm", issueTime.format(this.timeFormatter));
		result.put("model", this.wintemModel);
		result.put("domain", this.wintemDomain);
		result.put("deadlineTm", this.formatInstant(deadlineInstant));

		System.out.println("Target Directory : " + directory.getAbsolutePath());

		int totalCount = 0;
		int normalCount = 0;

		Instant firstWintemInstant = null;
		Instant lastWintemInstant = null;

		Path directoryPath = directory.toPath();

		// 디렉토리가 존재하지 않는 경우 생산 개수 0으로 평가
		if(!Files.notExists(directoryPath)) {

			if(!Files.isDirectory(directoryPath) || !Files.isReadable(directoryPath)) {
				throw new IOException("Directory is not accessible : " + directory.getAbsolutePath());
			}
			//WINTEM_KIM_RDPS_NOR_FL010_05H_202611241800.jpg
			String fileNamePattern = "WINTEM_KIM_RDPS_NOR" +
									 "_FL(" + this.heightPattern + ")_" +
									 "(" + this.fcstHourPattern + ")H_" +
									 issueTime.format(this.timeFormatter) + "\\.jpg";

			Pattern pattern = Pattern.compile(fileNamePattern);

			try (DirectoryStream<Path> stream = Files.newDirectoryStream(directoryPath)) {

				for(Path filePath : stream) {

					String fileName = filePath.getFileName().toString();

					// 평가 대상 파일명 검사
					if(!pattern.matcher(fileName).matches()) {
						continue;
					}

					// 파일 메타데이터 조회
					BasicFileAttributes attributes = Files.readAttributes(filePath, BasicFileAttributes.class);

					if(!attributes.isRegularFile()) {
						continue;
					}

					Instant modifiedInstant = attributes.lastModifiedTime().toInstant();

					totalCount++;

					// 생산 완료 기준시각 이내 생산된 파일 개수
					if(!modifiedInstant.isAfter(deadlineInstant)) {
						normalCount++;
					}

					// 최초 WINTEM 생산시각
					if(firstWintemInstant == null || modifiedInstant.isBefore(firstWintemInstant)) {
						firstWintemInstant = modifiedInstant;
					}

					// 최종 WINTEM 생산시각
					if(lastWintemInstant == null || modifiedInstant.isAfter(lastWintemInstant)) {
						lastWintemInstant = modifiedInstant;
					}
				}
			}
		}

		int delayCount = totalCount - normalCount;

		double score = this.calculateScore(totalCount, normalCount);

		String evalMessage = this.getEvaluationMessage(totalCount, normalCount);

		result.put("count", totalCount);
		result.put("normalCount", normalCount);
		result.put("delayCount", delayCount);
		result.put("firstWintemTm", this.formatInstant(firstWintemInstant));
		result.put("lastWintemTm", this.formatInstant(lastWintemInstant));
		result.put("score", score);
		result.put("evalMessage", evalMessage);

		return result;
	}

	/**
	 * 평가 점수 산정
	 */
	private double calculateScore(int totalCount, int normalCount) {

		if(normalCount >= this.normalFileCount) {
			return 100d;
		}

		// 정상 인정 개수 미만에 대한 점수 산정 기준
		return 0d;
	}

	/**
	 * 평가 결과 메시지 산정
	 */
	private String getEvaluationMessage(int totalCount, int normalCount) {

		if(normalCount >= this.normalFileCount) {
			return "NORMAL";
		}

		if(totalCount == 0) {
			return "MISSING";
		}

		if(totalCount < this.normalFileCount) {
			return "INCOMPLETE";
		}

		return "DELAY";
	}

	/**
	 * UTC 기준 시간 문자열 변환
	 */
	private String formatInstant(Instant instant) {

		if(instant == null) {
			return null;
		}

		return LocalDateTime.ofInstant(instant, ZoneOffset.UTC).format(this.secondFormatter);
	}

	/**
	 * 개별 평가 결과 출력
	 */
	private void printEvaluationResult(Map<String, Object> result) {

		System.out.println("------------------------------------------------------------");
		System.out.println(" Issue Time      : " + result.get("issuedTm"));
		System.out.println(" Deadline Time   : " + result.get("deadlineTm"));
		System.out.println(" WINTEM Model    : " + result.get("model"));
		System.out.println(" WINTEM Domain   : " + result.get("domain"));
		System.out.println(" Expected Count  : " + this.expectedFileCount);
		System.out.println(" Total Count     : " + result.get("count"));
		System.out.println(" Normal Count    : " + result.get("normalCount"));
		System.out.println(" Delay Count     : " + result.get("delayCount"));
		System.out.println(" First WINTEM TM : " + result.get("firstWintemTm"));
		System.out.println(" Last WINTEM TM  : " + result.get("lastWintemTm"));
		System.out.println(" Score           : " + result.get("score"));
		System.out.println(" Eval Message    : " + result.get("evalMessage"));
		System.out.println("------------------------------------------------------------");
	}

	/**
	 * 평가 결과 저장
	 */
	private void insertEvaluationResultList(List<Map<String, Object>> evaluationResultList) throws SQLException {

		if(evaluationResultList.isEmpty()) {
			return;
		}

		try (PreparedStatement pstmt = this.dbManager.getUnmanagedPrepareStatement(this.mergeEvaluationResultQuery)) {

			if(pstmt == null) {
				throw new SQLException("Failed to create evaluation PreparedStatement.");
			}

			int batchCount = 0;

			for(Map<String, Object> data : evaluationResultList) {

				pstmt.setString(1, this.getStringValue(data.get("issuedTm"), 12, "ISSUED_TM"));
				pstmt.setString(2, this.getStringValue(data.get("model"), 20, "MODEL"));
				pstmt.setString(3, this.getStringValue(data.get("domain"), 20, "DOMAIN"));
				pstmt.setInt(4, ((Number)data.get("count")).intValue());
				pstmt.setString(5, this.getStringValue(data.get("firstWintemTm"), 14, "FIRST_TM"));
				pstmt.setString(6, this.getStringValue(data.get("lastWintemTm"), 14, "LAST_TM"));
				pstmt.setDouble(7, ((Number)data.get("score")).doubleValue());
				pstmt.setString(8, this.getStringValue(data.get("evalMessage"), 20, "EVAL_MESSAGE"));

				pstmt.addBatch();

				batchCount++;

				if(batchCount >= 500) {

					pstmt.executeBatch();
					pstmt.clearBatch();

					batchCount = 0;
				}
			}

			if(batchCount > 0) {

				pstmt.executeBatch();
				pstmt.clearBatch();
			}
		}
	}

	/**
	 * 문자열 변환 및 컬럼 길이 검사
	 */
	private String getStringValue(Object value, int maxBytes, String columnName) throws SQLException {

		if(value == null) {
			return null;
		}

		String result = String.valueOf(value);

		int byteLength = result.getBytes(StandardCharsets.UTF_8).length;

		if(byteLength > maxBytes) {
			throw new SQLException(columnName + " exceeds " + maxBytes + " bytes. Actual [" + byteLength + "]");
		}

		return result;
	}

	public static void main(String[] args) {

		EvaluateWintemTml program = new EvaluateWintemTml();

		try {

			if(!program.initialize()) {

				System.out.println("Error : EvaluateWintem -> initialize failed");

				return;
			}

			program.process();

		} catch (Exception e) {

			e.printStackTrace();

		} finally {

			program.destroy();
		}
	}
}
