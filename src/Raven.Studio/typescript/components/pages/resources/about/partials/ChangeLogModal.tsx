import { Icon } from "components/common/Icon";
import { FlexGrow } from "components/common/FlexGrow";
import React, { ReactNode, useState } from "react";
import { aboutPageUrls } from "components/pages/resources/about/partials/common";
import { useServices } from "hooks/useServices";
import { useAsync } from "react-async-hook";
import { LazyLoad } from "components/common/LazyLoad";
import { LoadError } from "components/common/LoadError";
import genUtils from "common/generalUtils";
import { useAppSelector } from "components/store";
import { licenseSelectors } from "components/common/shell/licenseSlice";
import { clusterSelectors } from "components/common/shell/clusterSlice";
import { RichAlert } from "components/common/RichAlert";
import { EmptySet } from "components/common/EmptySet";
import { PageNavigation } from "components/common/PaginationBar";
import Button from "react-bootstrap/Button";
import OverlayTrigger from "components/common/OverlayTriggerWithMotion";
import Tooltip from "react-bootstrap/Tooltip";
import Modal from "components/common/Modal";
import { useStudioTranslation } from "hooks/useStudioTranslation";
import { StudioTrans } from "components/common/i18n/StudioTrans";

interface ChangelogModalProps {
    mode: "whatsNew" | "changeLog" | "hidden";
    onClose: () => void;
}

export function ChangeLogModal(props: ChangelogModalProps) {
    const t = useStudioTranslation("aboutPage");
    const { mode, onClose } = props;
    const { licenseService } = useServices();
    const isCloud = useAppSelector(licenseSelectors.statusValue("IsCloud"));
    const isDevBuild = useAppSelector(clusterSelectors.isDevBuild);
    const showUpgradeCompatibility = !isCloud && !isDevBuild;

    const [page, setPage] = useState(1);

    const asyncGetChangeLog = useAsync(
        () => licenseService.getChangeLog((page - 1) * changeLogItemsPerPage, changeLogItemsPerPage),
        [page],
        {
            setLoading: (state) => ({ ...state, loading: true }),
            setError: (error, state) => ({ ...state, status: "error", loading: false, error }),
        }
    );

    const changeLog = asyncGetChangeLog.result;
    const totalResults =
        mode === "whatsNew" ? changeLog?.TotalBuildsForLatestMajorMinor : changeLog?.TotalBuildsForUserMajorMinor;

    const pagination = changeLog
        ? { page, totalPages: Math.ceil(totalResults / changeLogItemsPerPage), onPageChange: setPage }
        : {};

    if (asyncGetChangeLog.loading) {
        return (
            <ModalWrapper onClose={onClose} mode={mode} {...pagination}>
                <LazyLoad active>
                    <h3>{t("changeLog.versionPlaceholder")}</h3>
                </LazyLoad>

                <LazyLoad active>
                    <div style={{ height: 200 }}></div>
                </LazyLoad>
            </ModalWrapper>
        );
    }

    if (asyncGetChangeLog.status === "error") {
        return (
            <ModalWrapper onClose={onClose} mode={mode} {...pagination}>
                <div className="m-3">
                    <LoadError />
                </div>
            </ModalWrapper>
        );
    }

    const versionsList =
        mode === "whatsNew"
            ? changeLog?.BuildCompatibilitiesForLatestMajorMinor
            : changeLog?.BuildCompatibilitiesForUserMajorMinor;

    if (!versionsList?.length) {
        const hasNoStableReleaseYet = isDevBuild && changeLog != null;

        return (
            <ModalWrapper onClose={onClose} mode={mode}>
                <div className="well rounded-3 p-4">
                    <EmptySet>
                        {hasNoStableReleaseYet
                            ? "No changelog yet. It appears once this version has a stable release."
                            : "No changelog available"}
                    </EmptySet>
                </div>
            </ModalWrapper>
        );
    }

    return (
        <ModalWrapper onClose={onClose} mode={mode} {...pagination}>
            {isDevBuild && (
                <RichAlert variant="info">
                    Nightly and development builds don&apos;t have their own changelog. Here are the latest stable
                    releases instead.
                </RichAlert>
            )}
            <div className="changelog-modal">
                {versionsList.map((build, index) => {
                    const downgradeTooltipId = `canDowngradeTooltip-${index}`;
                    const upgradeTooltipId = `canUpgradeTooltip-${index}`;

                    return (
                        <div key={build.FullVersion} className="mb-5">
                            <div className="d-flex align-items-center justify-content-between">
                                <h3>
                                    <StudioTrans
                                        ns="aboutPage"
                                        i18nKey="changeLog.buildTitle"
                                        components={{
                                            strong: <strong className="text-warning" />,
                                            icon: <Icon icon="star-filled" />,
                                        }}
                                        options={{
                                            version: build.FullVersion,
                                            date: genUtils.formatUtcDateAsLocal(
                                                build.ReleasedAt,
                                                genUtils.basicDateFormat
                                            ),
                                            context: mode === "whatsNew" ? "new" : undefined,
                                        }}
                                    />{" "}
                                </h3>
                                <div className="flex-horizontal">
                                    {showUpgradeCompatibility && (
                                        <React.Fragment key="upgrade-downgrade-info">
                                            <OverlayTrigger
                                                overlay={
                                                    <Tooltip id={downgradeTooltipId}>
                                                        <div className="px-2 py-1">
                                                            {build.CanDowngradeFollowingUpgrade
                                                                ? t("changeLog.downgradeAllowedTooltip")
                                                                : t("changeLog.downgradeNotAllowedTooltip")}
                                                        </div>
                                                    </Tooltip>
                                                }
                                            >
                                                <div className="well mx-1 px-3 py-1 small rounded-pill">
                                                    {build.CanDowngradeFollowingUpgrade ? (
                                                        <>
                                                            <Icon icon="check" color="success" />{" "}
                                                            {t("changeLog.canDowngrade")}
                                                        </>
                                                    ) : (
                                                        <>
                                                            <Icon icon="cancel" color="danger" />{" "}
                                                            {t("changeLog.cannotDowngrade")}
                                                        </>
                                                    )}
                                                </div>
                                            </OverlayTrigger>
                                            <OverlayTrigger
                                                overlay={
                                                    <Tooltip id={upgradeTooltipId}>
                                                        <div className="px-2 py-1">
                                                            {build.CanUpgrade
                                                                ? t("changeLog.upgradeAllowedTooltip")
                                                                : t("changeLog.upgradeNotAllowedTooltip")}
                                                        </div>
                                                    </Tooltip>
                                                }
                                            >
                                                <div className="well mx-1 px-3 py-1 small rounded-pill">
                                                    {build.CanUpgrade ? (
                                                        <>
                                                            <Icon icon="check" color="success" />{" "}
                                                            {t("changeLog.canUpgrade")}
                                                        </>
                                                    ) : (
                                                        <>
                                                            <Icon icon="license" color="danger" />{" "}
                                                            {t("changeLog.licenseUpgradeRequired")}
                                                        </>
                                                    )}
                                                </div>
                                            </OverlayTrigger>
                                        </React.Fragment>
                                    )}
                                </div>
                            </div>
                            <div
                                className="well rounded-3 p-4 mt-2 vstack changelog-content"
                                dangerouslySetInnerHTML={{ __html: build.ChangelogHtml }}
                            ></div>
                        </div>
                    );
                })}
            </div>
        </ModalWrapper>
    );
}

function ModalWrapper(
    props: {
        children: ReactNode;
        page?: number;
        totalPages?: number;
        onPageChange?: (page: number) => void;
    } & ChangelogModalProps
) {
    const t = useStudioTranslation("aboutPage");
    const { onClose, children, mode, page, totalPages, onPageChange } = props;
    return (
        <Modal show scrollable onHide={onClose} size="lg" contentClassName="modal-border bulge-warning">
            <Modal.Header className="vstack gap-4" onCloseClick={onClose}>
                <Icon icon="logs" color="warning" className="fs-1" margin="m-0" />
                <div className=" lead">
                    {mode === "whatsNew" ? t("changeLog.whatsNewTitle") : t("changeLog.changelogTitle")}
                </div>
            </Modal.Header>
            <Modal.Body className="vstack gap-4 position-relative">{children}</Modal.Body>
            <Modal.Footer>
                {mode === "whatsNew" && totalPages != null && (
                    <PageNavigation page={page} totalPages={totalPages} onPageChange={onPageChange} isSimple />
                )}
                <FlexGrow />
                <Button variant="outline-secondary" onClick={onClose} className="rounded-pill px-3">
                    {t("changeLog.close")}
                </Button>
                {mode === "whatsNew" && (
                    <Button
                        variant="outline-primary"
                        className="rounded-pill px-3"
                        href={aboutPageUrls.updateInstructions}
                    >
                        {t("changeLog.updateInstructions")} <Icon icon="newtab" margin="m-0" />
                    </Button>
                )}
            </Modal.Footer>
        </Modal>
    );
}

const changeLogItemsPerPage = 2;
