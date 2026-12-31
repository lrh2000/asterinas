// SPDX-License-Identifier: MPL-2.0

#define _GNU_SOURCE

#include <unistd.h>
#include <sys/wait.h>

#include "../../common/test.h"

FN_TEST(setresuid)
{
	uid_t ruid, euid, suid;

	TEST_SUCC(setresuid(0, 0, 0));
	TEST_SUCC(setresuid(-2, -1, -1));
	TEST_RES(getresuid(&ruid, &euid, &suid),
		 ruid == -2 && euid == 0 && suid == 0);

	TEST_SUCC(setresuid(0, 0, 0));
	TEST_SUCC(setresuid(-1, -2, -1));
	TEST_RES(getresuid(&ruid, &euid, &suid),
		 ruid == 0 && euid == -2 && suid == 0);

	TEST_SUCC(setresuid(0, 0, 0));
	TEST_SUCC(setresuid(-1, -1, -2));
	TEST_RES(getresuid(&ruid, &euid, &suid),
		 ruid == 0 && euid == 0 && suid == -2);

	TEST_SUCC(setresuid(0, 0, 0));
}
END_TEST()

FN_TEST(setresgid)
{
	gid_t rgid, egid, sgid;

	TEST_SUCC(setresgid(0, 0, 0));
	TEST_SUCC(setresgid(-2, -1, -1));
	TEST_RES(getresgid(&rgid, &egid, &sgid),
		 rgid == -2 && egid == 0 && sgid == 0);

	TEST_SUCC(setresgid(0, 0, 0));
	TEST_SUCC(setresgid(-1, -2, -1));
	TEST_RES(getresgid(&rgid, &egid, &sgid),
		 rgid == 0 && egid == -2 && sgid == 0);

	TEST_SUCC(setresgid(0, 0, 0));
	TEST_SUCC(setresgid(-1, -1, -2));
	TEST_RES(getresgid(&rgid, &egid, &sgid),
		 rgid == 0 && egid == 0 && sgid == -2);

	TEST_SUCC(setresgid(0, 0, 0));
}
END_TEST()

FN_TEST(setreuid)
{
	uid_t ruid, euid, suid;

	TEST_SUCC(setreuid(0, 0));
	TEST_SUCC(setreuid(-2, -1));
	TEST_RES(getresuid(&ruid, &euid, &suid),
		 ruid == -2 && euid == 0 && suid == 0);

	TEST_SUCC(setreuid(0, 0));
	TEST_SUCC(setreuid(-1, -2));
	TEST_RES(getresuid(&ruid, &euid, &suid),
		 ruid == 0 && euid == -2 && suid == -2);

	TEST_SUCC(setreuid(0, 0));
}
END_TEST()

FN_TEST(setregid)
{
	gid_t rgid, egid, sgid;

	TEST_SUCC(setregid(0, 0));
	TEST_SUCC(setregid(-2, -1));
	TEST_RES(getresgid(&rgid, &egid, &sgid),
		 rgid == -2 && egid == 0 && sgid == 0);

	TEST_SUCC(setregid(0, 0));
	TEST_SUCC(setregid(-1, -2));
	TEST_RES(getresgid(&rgid, &egid, &sgid),
		 rgid == 0 && egid == -2 && sgid == -2);

	TEST_SUCC(setregid(0, 0));
}
END_TEST()

FN_TEST(setuid)
{
	pid_t pid;
	int status;

	pid = TEST_SUCC(fork());
	if (pid == 0) {
		CHECK(setuid(-2));
		CHECK_WITH(getuid(), _ret == -2);

		CHECK_WITH(setuid(-1), _ret == -1 && errno == EINVAL);
		CHECK_WITH(getuid(), _ret == -2);

		exit(EXIT_SUCCESS);
	}

	TEST_RES(waitpid(pid, &status, 0),
		 WIFEXITED(status) && WEXITSTATUS(status) == 0);
}
END_TEST()

FN_TEST(setgid)
{
	pid_t pid;
	int status;

	pid = TEST_SUCC(fork());
	if (pid == 0) {
		CHECK(setuid(-2));
		CHECK_WITH(getuid(), _ret == -2);

		CHECK_WITH(setuid(-1), _ret == -1 && errno == EINVAL);
		CHECK_WITH(getuid(), _ret == -2);

		exit(EXIT_SUCCESS);
	}

	TEST_RES(waitpid(pid, &status, 0),
		 WIFEXITED(status) && WEXITSTATUS(status) == 0);
}
END_TEST()
